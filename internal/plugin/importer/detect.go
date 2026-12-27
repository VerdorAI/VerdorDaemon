package importer

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 外部插件包与市场清单探测
// ==============================

// DetectedPackage 表示在磁盘目录中识别出的外部插件原始元数据与路径线索。
type DetectedPackage struct {
	RootDir         string
	Ecosystem       corev1.ExternalPluginEcosystem
	Name            string
	DisplayName     string
	Version         string
	Description     string
	ManifestPath    string
	SkillRelPaths   []string
	CommandRelPaths []string
	AgentRelPaths   []string
	McpConfigValue  json.RawMessage
	HasInlineHooks  bool
	HasAppsField    bool
	HasLspInline    bool
	HasUserConfig   bool
	HasWorkflows    bool
	IconRelPath     string
	CodexPet        *CodexPetInfo
}

// MarketplaceCatalog 表示解析后的 Claude 或 Codex 市场目录清单。
type MarketplaceCatalog struct {
	Ecosystem corev1.ExternalPluginEcosystem
	Name      string
	RootDir   string
	Entries   []MarketplaceEntry
}

// MarketplaceEntry 表示市场清单中的单个插件条目。
type MarketplaceEntry struct {
	Name        string
	DisplayName string
	Version     string
	Description string
	Category    string
	SourceRaw   json.RawMessage
	Strict      *bool
	SkillPaths  []string
	HasLsp      bool
}

type rawPluginManifest struct {
	Name        string          `json:"name"`
	DisplayName string          `json:"displayName"`
	Version     string          `json:"version"`
	Description string          `json:"description"`
	Skills      json.RawMessage `json:"skills"`
	Commands    json.RawMessage `json:"commands"`
	Agents      json.RawMessage `json:"agents"`
	McpServers  json.RawMessage `json:"mcpServers"`
	Hooks       json.RawMessage `json:"hooks"`
	Apps        json.RawMessage `json:"apps"`
	LspServers  json.RawMessage `json:"lspServers"`
	UserConfig  json.RawMessage `json:"userConfig"`
	Workflows   json.RawMessage `json:"workflows"`
	Extensions  json.RawMessage `json:"extensions"`
	Interface   *struct {
		DisplayName      string `json:"displayName"`
		ShortDescription string `json:"shortDescription"`
		Logo             string `json:"logo"`
		ComposerIcon     string `json:"composerIcon"`
	} `json:"interface"`
}

// DetectMarketplace 检查 rootDir 是否为 Claude（.claude-plugin/marketplace.json）
// 或 Codex（.agents/plugins/marketplace.json）市场目录并解析条目；非市场目录返回 (nil, nil)。
func DetectMarketplace(rootDir string) (*MarketplaceCatalog, error) {
	claudeMkt := filepath.Join(rootDir, ".claude-plugin", "marketplace.json")
	if isRegularFileNoSymlink(claudeMkt) {
		return parseMarketplaceFile(claudeMkt, rootDir, corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_CLAUDE_CODE)
	}
	codexMkt := filepath.Join(rootDir, ".agents", "plugins", "marketplace.json")
	if isRegularFileNoSymlink(codexMkt) {
		return parseMarketplaceFile(codexMkt, rootDir, corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_CODEX)
	}
	return nil, nil
}

// ParseMarketplaceBytes 解析远端或本地获取的 marketplace.json 原文字节。
func ParseMarketplaceBytes(raw []byte, rootDir string, defaultEco corev1.ExternalPluginEcosystem) (*MarketplaceCatalog, error) {
	var doc struct {
		Name      string `json:"name"`
		Interface *struct {
			DisplayName string `json:"displayName"`
		} `json:"interface"`
		Plugins []struct {
			Name        string          `json:"name"`
			DisplayName string          `json:"displayName"`
			Version     string          `json:"version"`
			Description string          `json:"description"`
			Category    string          `json:"category"`
			Source      json.RawMessage `json:"source"`
			Strict      *bool           `json:"strict"`
			Skills      json.RawMessage `json:"skills"`
			LspServers  json.RawMessage `json:"lspServers"`
			Policy      json.RawMessage `json:"policy"`
		} `json:"plugins"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("parse marketplace.json: %w", err)
	}
	eco := defaultEco
	if eco == corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_UNSPECIFIED {
		if doc.Interface != nil {
			eco = corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_CODEX
		} else {
			eco = corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_CLAUDE_CODE
		}
	}
	cat := &MarketplaceCatalog{
		Ecosystem: eco,
		Name:      strings.TrimSpace(doc.Name),
		RootDir:   rootDir,
	}
	for _, p := range doc.Plugins {
		if len(p.Policy) > 0 && eco == corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_UNSPECIFIED {
			cat.Ecosystem = corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_CODEX
		}
		lsp := bytes.TrimSpace(p.LspServers)
		cat.Entries = append(cat.Entries, MarketplaceEntry{
			Name:        strings.TrimSpace(p.Name),
			DisplayName: strings.TrimSpace(p.DisplayName),
			Version:     strings.TrimSpace(p.Version),
			Description: strings.TrimSpace(p.Description),
			Category:    strings.TrimSpace(p.Category),
			SourceRaw:   p.Source,
			Strict:      p.Strict,
			SkillPaths:  parseStringOrSlice(p.Skills),
			HasLsp:      len(lsp) > 0 && string(lsp) != "null",
		})
	}
	return cat, nil
}

// DetectPackage 按「.codex-plugin/plugin.json → .claude-plugin/plugin.json → 包根 plugin.json → 特征目录兜底」
// 探测单个插件包并返回标准化中间描述。
func DetectPackage(rootDir string, fallback *MarketplaceEntry) (*DetectedPackage, error) {
	absRoot, err := filepath.Abs(strings.TrimSpace(rootDir))
	if err != nil {
		return nil, fmt.Errorf("resolve plugin root: %w", err)
	}
	st, err := os.Stat(absRoot)
	if err != nil || !st.IsDir() {
		return nil, fmt.Errorf("plugin directory %q does not exist", absRoot)
	}

	codexManifest := filepath.Join(absRoot, ".codex-plugin", "plugin.json")
	claudeManifest := filepath.Join(absRoot, ".claude-plugin", "plugin.json")
	rootManifest := filepath.Join(absRoot, "plugin.json")

	var manifestPath string
	var eco corev1.ExternalPluginEcosystem
	switch {
	case isRegularFileNoSymlink(codexManifest):
		manifestPath = codexManifest
		eco = corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_CODEX
	case isRegularFileNoSymlink(claudeManifest):
		manifestPath = claudeManifest
		eco = corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_CLAUDE_CODE
	case isRegularFileNoSymlink(rootManifest):
		manifestPath = rootManifest
		eco = corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_CODEX
	}

	pkg := &DetectedPackage{
		RootDir:   absRoot,
		Ecosystem: eco,
	}

	if manifestPath != "" {
		raw, rErr := os.ReadFile(manifestPath)
		if rErr != nil {
			return nil, fmt.Errorf("read manifest %q: %w", manifestPath, rErr)
		}
		var m rawPluginManifest
		if uErr := json.Unmarshal(raw, &m); uErr != nil {
			return nil, fmt.Errorf("parse manifest %q: %w", manifestPath, uErr)
		}
		pkg.ManifestPath = manifestPath
		pkg.Name = strings.TrimSpace(m.Name)
		pkg.DisplayName = strings.TrimSpace(m.DisplayName)
		pkg.Version = strings.TrimSpace(m.Version)
		pkg.Description = strings.TrimSpace(m.Description)
		pkg.SkillRelPaths = parseStringOrSlice(m.Skills)
		pkg.CommandRelPaths = parseStringOrSlice(m.Commands)
		pkg.AgentRelPaths = parseStringOrSlice(m.Agents)
		pkg.McpConfigValue = m.McpServers
		pkg.HasInlineHooks = isNonEmptyJSON(m.Hooks)
		pkg.HasAppsField = isNonEmptyJSON(m.Apps)
		pkg.HasLspInline = isNonEmptyJSON(m.LspServers)
		pkg.HasUserConfig = isNonEmptyJSON(m.UserConfig)
		pkg.HasWorkflows = isNonEmptyJSON(m.Workflows)
		if m.Interface != nil {
			if pkg.DisplayName == "" {
				pkg.DisplayName = strings.TrimSpace(m.Interface.DisplayName)
			}
			if pkg.Description == "" {
				pkg.Description = strings.TrimSpace(m.Interface.ShortDescription)
			}
			if logo := strings.TrimSpace(m.Interface.Logo); logo != "" {
				pkg.IconRelPath = logo
			} else if icon := strings.TrimSpace(m.Interface.ComposerIcon); icon != "" {
				pkg.IconRelPath = icon
			}
		}
		if manifestPath == rootManifest && m.Interface == nil && !isNonEmptyJSON(m.Apps) && !strings.Contains(string(m.Extensions), "com.openai") {
			pkg.Ecosystem = corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_CLAUDE_CODE
		}
	} else {
		if pet, petErr := DetectCodexPetDir(absRoot); petErr == nil && pet != nil {
			pkg.Ecosystem = corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_CODEX
			pkg.ManifestPath = filepath.Join(absRoot, "pet.json")
			pkg.Name = pet.ID
			pkg.DisplayName = pet.DisplayName
			pkg.Version = pet.Version
			pkg.Description = pet.Description
			pkg.CodexPet = pet
		} else {
			hasMcp := isRegularFileNoSymlink(filepath.Join(absRoot, ".mcp.json"))
			hasSkills := isDirExists(filepath.Join(absRoot, "skills"))
			hasCommands := isDirExists(filepath.Join(absRoot, "commands"))
			if !hasMcp && !hasSkills && !hasCommands && fallback == nil {
				return nil, errors.New("未探测到 .codex-plugin/plugin.json、.claude-plugin/plugin.json、plugin.json、pet.json、.mcp.json 或 skills/ 目录")
			}
			pkg.Ecosystem = corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_MANIFESTLESS
			if fallback != nil {
				pkg.HasLspInline = fallback.HasLsp
			}
		}
	}

	if fallback != nil {
		if pkg.Name == "" {
			pkg.Name = fallback.Name
		}
		if pkg.DisplayName == "" {
			pkg.DisplayName = fallback.DisplayName
		}
		if pkg.Version == "" {
			pkg.Version = fallback.Version
		}
		if pkg.Description == "" {
			pkg.Description = fallback.Description
		}
		if len(pkg.SkillRelPaths) == 0 && len(fallback.SkillPaths) > 0 {
			pkg.SkillRelPaths = append([]string(nil), fallback.SkillPaths...)
		}
	}

	if pkg.Name == "" {
		pkg.Name = filepath.Base(absRoot)
	}
	if pkg.DisplayName == "" {
		pkg.DisplayName = pkg.Name
	}
	if pkg.Version == "" || strings.EqualFold(pkg.Version, "unknown") {
		pkg.Version = "0.1.0"
	}
	if len(pkg.SkillRelPaths) == 0 {
		pkg.SkillRelPaths = []string{"skills"}
	}
	if len(pkg.CommandRelPaths) == 0 {
		pkg.CommandRelPaths = []string{"commands"}
	}
	if len(pkg.AgentRelPaths) == 0 {
		pkg.AgentRelPaths = []string{"agents"}
	}
	return pkg, nil
}

// ==============================
// 私有解析辅助函数
// ==============================

func parseMarketplaceFile(path, rootDir string, eco corev1.ExternalPluginEcosystem) (*MarketplaceCatalog, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read marketplace %q: %w", path, err)
	}
	return ParseMarketplaceBytes(raw, rootDir, eco)
}

func parseStringOrSlice(raw json.RawMessage) []string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return nil
	}
	var single string
	if err := json.Unmarshal(trimmed, &single); err == nil {
		s := strings.TrimSpace(single)
		if s == "" {
			return nil
		}
		return []string{s}
	}
	var arr []string
	if err := json.Unmarshal(trimmed, &arr); err == nil {
		return utility.TrimNonBlank(arr)
	}
	return nil
}

func isRegularFileNoSymlink(path string) bool {
	regular, _ := utility.IsRegularFileNoSymlink(path)
	return regular
}

func isDirExists(path string) bool {
	st, err := os.Stat(path)
	return err == nil && st.IsDir()
}

func isNonEmptyJSON(raw json.RawMessage) bool {
	t := string(bytes.TrimSpace(raw))
	return t != "" && t != "null" && t != "{}" && t != "[]"
}
