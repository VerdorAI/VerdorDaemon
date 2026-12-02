// Package plugin implements VerdorDaemon's pluggable runtime host (go-grpc-plugins,
// wazero WASM sandbox, and MCP adapter), manifest/trust governance, HostCallbackService
// permission proxy, and AI/Preview/UI integration per spec/0005 and design/0014.
package plugin

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/zephyr-agentic/ZephyrDaemon/pkg/pluginsdk"
)

const (
	// MinSheetWidthRatio is the lower safety clamp for plugin Right Side Sheet width.
	MinSheetWidthRatio = 0.45
	// MaxSheetWidthRatio is the upper safety clamp for plugin Right Side Sheet width.
	MaxSheetWidthRatio = 0.80
	// DefaultSheetWidthRatio is the default Right Side Sheet width ratio (3/4 viewport).
	DefaultSheetWidthRatio = 0.75

	// MaxPluginAssetBytes caps static asset reads served via verdor-plugin:// (5 MiB).
	MaxPluginAssetBytes = 5 * 1024 * 1024
	// MaxTuiFrameBytes caps a single RenderTui ANSI/UTF-8 frame payload (256 KiB).
	MaxTuiFrameBytes = 256 * 1024
)

var (
	pluginIDRegex = regexp.MustCompile(`^[a-z][a-z0-9-]{1,47}$`)
	abilityRegex  = regexp.MustCompile(`^[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*@v[1-9][0-9]*$`)
	toolNameRegex = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,63}$`)

	reservedPrefixes = []string{"verdor-", "core-", "builtin-", "system-"}

	// KnownOpenAbilities enumerates the 11 open Ability identifiers frozen by spec/0005.
	KnownOpenAbilities = map[string]string{
		pluginsdk.AbilityAITools:      "provides",
		pluginsdk.AbilityUIRightSide:  "provides",
		pluginsdk.AbilityUISDUI:       "provides",
		pluginsdk.AbilityUIIframe:     "provides",
		pluginsdk.AbilityUITuiCanvas:  "provides",
		pluginsdk.AbilityLinkCard:     "provides",
		pluginsdk.AbilityBoardStatus:  "provides",
		pluginsdk.AbilityHostHTTP:     "uses",
		pluginsdk.AbilityHostSecret:   "uses",
		pluginsdk.AbilityHostSession:  "uses",
		pluginsdk.AbilityHostUiEffect: "uses",
	}

	// HostSupportedAbilities lists all abilities supported by this VerdorDaemon build.
	HostSupportedAbilities = []string{
		pluginsdk.AbilityAITools,
		pluginsdk.AbilityUIRightSide,
		pluginsdk.AbilityUISDUI,
		pluginsdk.AbilityUIIframe,
		pluginsdk.AbilityUITuiCanvas,
		pluginsdk.AbilityLinkCard,
		pluginsdk.AbilityBoardStatus,
		pluginsdk.AbilityHostHTTP,
		pluginsdk.AbilityHostSecret,
		pluginsdk.AbilityHostSession,
		pluginsdk.AbilityHostUiEffect,
	}
)

// Manifest represents a plugin's static manifest.json declaration (design/0014 §Data & Interfaces).
type Manifest struct {
	SchemaVersion int               `json:"schemaVersion"`
	ID            string            `json:"id"`
	DisplayName   string            `json:"displayName"`
	Version       string            `json:"version"`
	Description   string            `json:"description,omitempty"`
	Runtime       RuntimeConfig     `json:"runtime"`
	Abilities     AbilitiesConfig   `json:"abilities"`
	Permissions   []string          `json:"permissions,omitempty"`
	Links         []LinkRuleConfig  `json:"links,omitempty"`
	RightSide     *RightSideConfig  `json:"rightSide,omitempty"`
	Tools         []ToolConfig      `json:"tools,omitempty"`
}

// RuntimeConfig declares how VerdorDaemon launches or binds the plugin backend.
type RuntimeConfig struct {
	Kind            string `json:"kind"` // "grpc" | "wasm" | "mcp"
	Entrypoint      string `json:"entrypoint,omitempty"`
	McpServer       string `json:"mcpServer,omitempty"`
	KeepAlive       bool   `json:"keepAlive,omitempty"`
	MinHostProtocol uint32 `json:"minHostProtocol,omitempty"`
}

// AbilitiesConfig declares open Ability identifiers provided and used by the plugin.
type AbilitiesConfig struct {
	Provides []string `json:"provides,omitempty"`
	Uses     []string `json:"uses,omitempty"`
}

// LinkRuleConfig declares URL patterns eligible for link.card@v1 resolution.
type LinkRuleConfig struct {
	ID       string   `json:"id"`
	Patterns []string `json:"patterns"`
	Icon     string   `json:"icon,omitempty"`
}

// RightSideSheetConfig configures Right Side expandable Sheet behavior.
type RightSideSheetConfig struct {
	Enabled           bool    `json:"enabled"`
	Policy            string  `json:"policy,omitempty"` // "locked-compact" | "sheet-on-select" | "sheet-on-open"
	DefaultWidthRatio float64 `json:"defaultWidthRatio,omitempty"`
}

// RightSideConfig declares Right Side tab/launchpad registration and UI mode.
type RightSideConfig struct {
	Register       bool                  `json:"register"`
	Title          string                `json:"title,omitempty"`
	Icon           string                `json:"icon,omitempty"`
	UIMode         string                `json:"uiMode,omitempty"` // "declarative" | "html"
	Entry          string                `json:"entry,omitempty"`
	Sheet          *RightSideSheetConfig `json:"sheet,omitempty"`
	MobileFallback string                `json:"mobileFallback,omitempty"`
	TuiFallback    string                `json:"tuiFallback,omitempty"`
}

// ToolConfig declares a static AI tool descriptor exposed by the plugin.
type ToolConfig struct {
	Name             string          `json:"name"`
	Description      string          `json:"description"`
	RequiresApproval bool            `json:"requiresApproval,omitempty"`
	InputSchema      json.RawMessage `json:"inputSchema,omitempty"`
}

// IsReservedPluginID reports whether id uses an official internal reserved prefix.
func IsReservedPluginID(id string) bool {
	lower := strings.ToLower(strings.TrimSpace(id))
	for _, prefix := range reservedPrefixes {
		if strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	return false
}

// ClampSheetWidthRatio clamps a requested Sheet ratio into [0.45, 0.80] with default 0.75.
func ClampSheetWidthRatio(ratio float64) float64 {
	if ratio <= 0 || math.IsNaN(ratio) || math.IsInf(ratio, 0) {
		return DefaultSheetWidthRatio
	}
	if ratio < MinSheetWidthRatio {
		return MinSheetWidthRatio
	}
	if ratio > MaxSheetWidthRatio {
		return MaxSheetWidthRatio
	}
	return ratio
}

// EffectiveSheetConfig returns normalized Sheet policy and clamped width ratio.
func (m *Manifest) EffectiveSheetConfig() (enabled bool, policy string, ratio float64) {
	if m == nil || m.RightSide == nil || !m.HasProvidedAbility(pluginsdk.AbilityUIRightSide) || !m.RightSide.Register {
		return false, "locked-compact", DefaultSheetWidthRatio
	}
	if m.RightSide.Sheet == nil || !m.RightSide.Sheet.Enabled {
		return false, "locked-compact", DefaultSheetWidthRatio
	}
	policy = strings.TrimSpace(m.RightSide.Sheet.Policy)
	switch policy {
	case "sheet-on-select", "sheet-on-open":
	default:
		return false, "locked-compact", DefaultSheetWidthRatio
	}
	return true, policy, ClampSheetWidthRatio(m.RightSide.Sheet.DefaultWidthRatio)
}

// HasProvidedAbility checks whether ability is declared in abilities.provides.
func (m *Manifest) HasProvidedAbility(ability string) bool {
	return m != nil && slices.Contains(m.Abilities.Provides, ability)
}

// HasUsedAbility checks whether ability is declared in abilities.uses.
func (m *Manifest) HasUsedAbility(ability string) bool {
	return m != nil && slices.Contains(m.Abilities.Uses, ability)
}

// HasPermission checks whether perm is statically declared in manifest.permissions.
func (m *Manifest) HasPermission(perm string) bool {
	return m != nil && slices.Contains(m.Permissions, perm)
}

// LoadManifest reads, parses, validates, and hashes a plugin directory's manifest.json.
func LoadManifest(pluginDir string, allowReserved bool) (*Manifest, string, error) {
	manifestPath := filepath.Join(pluginDir, "manifest.json")
	info, err := os.Lstat(manifestPath)
	if err != nil {
		return nil, "", fmt.Errorf("stat manifest.json: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, "", errors.New("manifest.json must be a regular file (symlinks forbidden)")
	}
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		return nil, "", fmt.Errorf("read manifest.json: %w", err)
	}

	var m Manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, "", fmt.Errorf("parse manifest.json: %w", err)
	}
	if err := ValidateManifest(&m, allowReserved); err != nil {
		return nil, "", err
	}
	hash, err := ComputeManifestHash(pluginDir, raw, m.Runtime.Kind, m.Runtime.Entrypoint)
	if err != nil {
		return nil, "", err
	}
	return &m, hash, nil
}

// ValidateManifest enforces spec/0005 & design/0014 structural and security invariants.
func ValidateManifest(m *Manifest, allowReserved bool) error {
	if m == nil {
		return errors.New("manifest is nil")
	}
	if m.SchemaVersion != 1 {
		return fmt.Errorf("unsupported manifest schemaVersion %d (expected 1)", m.SchemaVersion)
	}
	if !pluginIDRegex.MatchString(m.ID) {
		return fmt.Errorf("invalid plugin id %q (must match %s)", m.ID, pluginIDRegex.String())
	}
	if !allowReserved && IsReservedPluginID(m.ID) {
		return fmt.Errorf("plugin id %q uses a reserved official prefix", m.ID)
	}
	if strings.TrimSpace(m.DisplayName) == "" {
		m.DisplayName = m.ID
	}
	if strings.TrimSpace(m.Version) == "" {
		m.Version = "0.1.0"
	}

	switch m.Runtime.Kind {
	case "grpc", "wasm":
		if strings.TrimSpace(m.Runtime.Entrypoint) == "" {
			return fmt.Errorf("runtime.entrypoint is required for runtime.kind=%q", m.Runtime.Kind)
		}
		if filepath.IsAbs(m.Runtime.Entrypoint) || strings.Contains(filepath.ToSlash(m.Runtime.Entrypoint), "..") {
			return fmt.Errorf("runtime.entrypoint %q must be a safe relative path", m.Runtime.Entrypoint)
		}
	case "mcp":
		if strings.TrimSpace(m.Runtime.McpServer) == "" {
			return errors.New("runtime.mcpServer is required for runtime.kind=\"mcp\"")
		}
	default:
		return fmt.Errorf("unsupported runtime.kind %q (expected grpc, wasm, or mcp)", m.Runtime.Kind)
	}

	if m.Runtime.MinHostProtocol > pluginsdk.ProtocolVersion {
		return fmt.Errorf("plugin requires host protocol %d > supported %d; please upgrade VerdorDaemon",
			m.Runtime.MinHostProtocol, pluginsdk.ProtocolVersion)
	}

	for _, ab := range m.Abilities.Provides {
		if !abilityRegex.MatchString(ab) {
			return fmt.Errorf("invalid provides ability %q", ab)
		}
		if dir, known := KnownOpenAbilities[ab]; known && dir != "provides" {
			return fmt.Errorf("ability %q must be declared under abilities.uses, not provides", ab)
		}
	}
	for _, ab := range m.Abilities.Uses {
		if !abilityRegex.MatchString(ab) {
			return fmt.Errorf("invalid uses ability %q", ab)
		}
		if dir, known := KnownOpenAbilities[ab]; known && dir != "uses" {
			return fmt.Errorf("ability %q must be declared under abilities.provides, not uses", ab)
		}
	}

	if m.RightSide != nil {
		if m.RightSide.UIMode != "" && m.RightSide.UIMode != "declarative" && m.RightSide.UIMode != "html" {
			return fmt.Errorf("invalid rightSide.uiMode %q", m.RightSide.UIMode)
		}
		if m.RightSide.Sheet != nil {
			if p := strings.TrimSpace(m.RightSide.Sheet.Policy); p != "" && p != "locked-compact" && p != "sheet-on-select" && p != "sheet-on-open" {
				return fmt.Errorf("invalid rightSide.sheet.policy %q", p)
			}
			m.RightSide.Sheet.DefaultWidthRatio = ClampSheetWidthRatio(m.RightSide.Sheet.DefaultWidthRatio)
		}
	}

	for _, tool := range m.Tools {
		if !toolNameRegex.MatchString(tool.Name) {
			return fmt.Errorf("invalid tool name %q", tool.Name)
		}
	}
	return nil
}

// ComputeManifestHash computes sha256(manifest.json || 0x00 || entrypoint bytes)
// so modifying any byte in either the manifest or entrypoint revokes workspace trust.
func ComputeManifestHash(pluginDir string, manifestBytes []byte, runtimeKind, entrypointRel string) (string, error) {
	h := sha256.New()
	h.Write(manifestBytes)
	h.Write([]byte{0})

	if runtimeKind == "grpc" || runtimeKind == "wasm" {
		cleaned := filepath.Clean(entrypointRel)
		absEntry := filepath.Join(pluginDir, cleaned)
		rel, err := filepath.Rel(pluginDir, absEntry)
		if err != nil || strings.HasPrefix(rel, "..") {
			return "", fmt.Errorf("entrypoint %q escapes plugin directory", entrypointRel)
		}
		info, err := os.Lstat(absEntry)
		if err != nil {
			return "", fmt.Errorf("stat entrypoint %q: %w", entrypointRel, err)
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return "", fmt.Errorf("entrypoint %q must be a regular file", entrypointRel)
		}
		data, err := os.ReadFile(absEntry)
		if err != nil {
			return "", fmt.Errorf("read entrypoint %q: %w", entrypointRel, err)
		}
		h.Write(data)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// ResolveEntrypointPath safely resolves the relative entrypoint inside pluginDir.
func ResolveEntrypointPath(pluginDir, entrypointRel string) (string, error) {
	cleaned := filepath.Clean(entrypointRel)
	if filepath.IsAbs(cleaned) || strings.HasPrefix(cleaned, "..") {
		return "", fmt.Errorf("entrypoint %q must stay within plugin directory", entrypointRel)
	}
	abs := filepath.Join(pluginDir, cleaned)
	rel, err := filepath.Rel(pluginDir, abs)
	if err != nil || strings.HasPrefix(rel, "..") {
		return "", fmt.Errorf("entrypoint %q escapes plugin directory", entrypointRel)
	}
	return abs, nil
}

// QualifiedToolName returns the canonical AgentHarness tool name: plugin__<id>__<tool>.
func QualifiedToolName(pluginID, toolName string) string {
	return fmt.Sprintf("plugin__%s__%s", pluginID, toolName)
}

// ParseQualifiedToolName splits plugin__<id>__<tool> back into (pluginID, toolName).
func ParseQualifiedToolName(qualified string) (pluginID, toolName string, ok bool) {
	if !strings.HasPrefix(qualified, "plugin__") {
		return "", "", false
	}
	rest := strings.TrimPrefix(qualified, "plugin__")
	idx := strings.Index(rest, "__")
	if idx <= 0 || idx+2 >= len(rest) {
		return "", "", false
	}
	return rest[:idx], rest[idx+2:], true
}

// MatchURLPattern checks whether rawURL matches a declarative pattern such as
// "https://linear.app/{workspace}/issue/{issueId}" or "https://example.com/items/*".
func MatchURLPattern(pattern, rawURL string) bool {
	p := strings.TrimSpace(pattern)
	u := strings.TrimSpace(rawURL)
	if p == "" || u == "" {
		return false
	}
	pu, err1 := url.Parse(p)
	tu, err2 := url.Parse(u)
	if err1 != nil || err2 != nil {
		return false
	}
	if !strings.EqualFold(pu.Scheme, tu.Scheme) {
		return false
	}
	if !strings.EqualFold(pu.Host, tu.Host) {
		return false
	}
	pSegs := splitPathSegments(pu.Path)
	tSegs := splitPathSegments(tu.Path)
	for i, seg := range pSegs {
		if seg == "*" {
			return true
		}
		if i >= len(tSegs) {
			return false
		}
		if strings.HasPrefix(seg, "{") && strings.HasSuffix(seg, "}") && len(seg) > 2 {
			if tSegs[i] == "" {
				return false
			}
			continue
		}
		if seg != tSegs[i] {
			return false
		}
	}
	return len(pSegs) == len(tSegs)
}

func splitPathSegments(p string) []string {
	trimmed := strings.Trim(p, "/")
	if trimmed == "" {
		return nil
	}
	return strings.Split(trimmed, "/")
}
