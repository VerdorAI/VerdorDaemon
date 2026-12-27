package importer

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
)

// ==============================
// 本机 Claude Code 与 Codex 插件缓存扫描
// ==============================

// ScanLocalExternalPlugins 只读扫描宿主机 `~/.claude/plugins/` 与 `~/.codex/`，
// 结合 `pluginsDir` 中已导入的 `.verdor-import.json` 汇总候选列表与安装状态（默认中文兼容）。
func ScanLocalExternalPlugins(homeDir, pluginsDir string, includeDisabled bool) ([]Candidate, []string, error) {
	return ScanLocalExternalPluginsLocalized(homeDir, pluginsDir, includeDisabled, i18n.LocaleZhCN)
}

// ScanLocalExternalPluginsLocalized 按目标 locale 扫描宿主机外部插件缓存并返回本地化告警。
func ScanLocalExternalPluginsLocalized(homeDir, pluginsDir string, includeDisabled bool, locale string) ([]Candidate, []string, error) {
	loc := i18n.ResolveLocale(locale)
	home := strings.TrimSpace(homeDir)
	if home == "" {
		var err error
		home, err = os.UserHomeDir()
		if err != nil {
			return nil, nil, err
		}
	}

	installedByKey := loadInstalledImportIndex(pluginsDir)
	var out []Candidate
	var warnings []string

	claudeCandidates, claudeWarns := scanClaudeInstalledPlugins(loc, home, includeDisabled, installedByKey)
	out = append(out, claudeCandidates...)
	warnings = append(warnings, claudeWarns...)

	codexCandidates, codexWarns := scanCodexCachedPlugins(loc, home, includeDisabled, installedByKey)
	out = append(out, codexCandidates...)
	warnings = append(warnings, codexWarns...)

	sort.Slice(out, func(i, j int) bool {
		if out[i].Ecosystem != out[j].Ecosystem {
			return out[i].Ecosystem < out[j].Ecosystem
		}
		if out[i].MarketplaceName != out[j].MarketplaceName {
			return out[i].MarketplaceName < out[j].MarketplaceName
		}
		return out[i].Name < out[j].Name
	})
	return out, warnings, nil
}

// LoadImportOrigin 读取已安装插件目录下的 `.verdor-import.json`；不存在时返回 (nil, nil)。
func LoadImportOrigin(pluginDir string) (*ImportOriginFile, error) {
	path := filepath.Join(pluginDir, ".verdor-import.json")
	if !isRegularFileNoSymlink(path) {
		return nil, nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var origin ImportOriginFile
	if err := json.Unmarshal(raw, &origin); err != nil {
		return nil, err
	}
	return &origin, nil
}

// ==============================
// 私有扫描实现（Claude Code / Codex / 已装索引）
// ==============================

type installedImportRef struct {
	PluginID string
	Origin   *ImportOriginFile
}

func loadInstalledImportIndex(pluginsDir string) map[string]installedImportRef {
	index := make(map[string]installedImportRef)
	if strings.TrimSpace(pluginsDir) == "" {
		return index
	}
	entries, err := os.ReadDir(pluginsDir)
	if err != nil {
		return index
	}
	for _, ent := range entries {
		if !ent.IsDir() || strings.HasPrefix(ent.Name(), ".") {
			continue
		}
		pDir := filepath.Join(pluginsDir, ent.Name())
		origin, oErr := LoadImportOrigin(pDir)
		if oErr != nil || origin == nil || strings.TrimSpace(origin.ExternalKey) == "" {
			continue
		}
		key := origin.Ecosystem + "::" + origin.ExternalKey
		index[key] = installedImportRef{
			PluginID: ent.Name(),
			Origin:   origin,
		}
	}
	return index
}

func resolveInstallStatus(index map[string]installedImportRef, eco corev1.ExternalPluginEcosystem, externalKey, version, revision string) (string, string) {
	ref, ok := index[EcosystemString(eco)+"::"+externalKey]
	if !ok || ref.Origin == nil {
		return "", "not_installed"
	}
	if revision != "" && ref.Origin.Source.Revision != "" && revision != ref.Origin.Source.Revision {
		return ref.PluginID, "installed_update_available"
	}
	if version != "" && ref.Origin.Source.Version != "" && version != ref.Origin.Source.Version {
		return ref.PluginID, "installed_update_available"
	}
	return ref.PluginID, "installed_same"
}

func scanClaudeInstalledPlugins(locale, home string, includeDisabled bool, installed map[string]installedImportRef) ([]Candidate, []string) {
	claudeRoot := filepath.Join(home, ".claude")
	installedFile := filepath.Join(claudeRoot, "plugins", "installed_plugins.json")
	if !isRegularFileNoSymlink(installedFile) {
		return nil, nil
	}
	raw, err := os.ReadFile(installedFile)
	if err != nil {
		return nil, []string{i18n.T(locale, "plugin.importer_warn_claude_read", map[string]string{"error": err.Error()})}
	}
	var doc struct {
		Version int `json:"version"`
		Plugins map[string][]struct {
			Scope        string `json:"scope"`
			InstallPath  string `json:"installPath"`
			Version      string `json:"version"`
			GitCommitSha string `json:"gitCommitSha"`
		} `json:"plugins"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, []string{i18n.T(locale, "plugin.importer_warn_claude_parse", map[string]string{"error": err.Error()})}
	}

	enabledMap := loadClaudeEnabledPlugins(filepath.Join(claudeRoot, "settings.json"))
	var out []Candidate
	var warnings []string
	for extKey, installs := range doc.Plugins {
		if len(installs) == 0 {
			continue
		}
		entry := installs[0]
		enabled := enabledMap[extKey]
		if !includeDisabled && !enabled {
			continue
		}
		name, mkt := splitPluginSelector(extKey)
		installPath := strings.TrimSpace(entry.InstallPath)
		if installPath == "" || !isDirExists(installPath) {
			warnings = append(warnings, i18n.T(locale, "plugin.importer_warn_claude_cache_missing", map[string]string{"key": extKey}))
			continue
		}
		pkg, pErr := DetectPackage(installPath, nil)
		displayName := name
		desc := ""
		ver := strings.TrimSpace(entry.Version)
		if pErr == nil && pkg != nil {
			if pkg.DisplayName != "" {
				displayName = pkg.DisplayName
			}
			desc = pkg.Description
			if ver == "" || strings.EqualFold(ver, "unknown") {
				ver = pkg.Version
			}
		}
		if ver == "" || strings.EqualFold(ver, "unknown") {
			ver = "0.1.0"
		}
		instID, status := resolveInstallStatus(installed, corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_CLAUDE_CODE, extKey, ver, entry.GitCommitSha)
		out = append(out, Candidate{
			Ecosystem:         corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_CLAUDE_CODE,
			SourceKind:        corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_CLAUDE_CACHE,
			ExternalKey:       extKey,
			Name:              name,
			DisplayName:       displayName,
			Version:           ver,
			Description:       desc,
			MarketplaceName:   mkt,
			SourceLocation:    installPath,
			SourceRevision:    strings.TrimSpace(entry.GitCommitSha),
			EnabledInOrigin:   enabled,
			InstalledPluginID: instID,
			InstallStatus:     status,
		})
	}
	return out, warnings
}

func loadClaudeEnabledPlugins(settingsPath string) map[string]bool {
	out := make(map[string]bool)
	if !isRegularFileNoSymlink(settingsPath) {
		return out
	}
	raw, err := os.ReadFile(settingsPath)
	if err != nil {
		return out
	}
	var doc struct {
		EnabledPlugins map[string]bool `json:"enabledPlugins"`
	}
	if err := json.Unmarshal(raw, &doc); err == nil && doc.EnabledPlugins != nil {
		return doc.EnabledPlugins
	}
	return out
}

func scanCodexCachedPlugins(locale, home string, includeDisabled bool, installed map[string]installedImportRef) ([]Candidate, []string) {
	codexRoot := resolveCodexHomeForScan(home)
	var out []Candidate
	var warnings []string

	cacheDir := filepath.Join(codexRoot, "plugins", "cache")
	if isDirExists(cacheDir) {
		enabledMap := loadCodexEnabledPlugins(filepath.Join(codexRoot, "config.toml"))
		mktDirs, err := os.ReadDir(cacheDir)
		if err != nil {
			warnings = append(warnings, i18n.T(locale, "plugin.importer_warn_codex_read", map[string]string{"error": err.Error()}))
		} else {
			for _, mktEnt := range mktDirs {
				if !mktEnt.IsDir() || strings.HasPrefix(mktEnt.Name(), ".") {
					continue
				}
				mktName := mktEnt.Name()
				mktPath := filepath.Join(cacheDir, mktName)
				plugDirs, pErr := os.ReadDir(mktPath)
				if pErr != nil {
					continue
				}
				for _, plugEnt := range plugDirs {
					if !plugEnt.IsDir() || strings.HasPrefix(plugEnt.Name(), ".") {
						continue
					}
					plugName := plugEnt.Name()
					plugPath := filepath.Join(mktPath, plugName)
					extKey := plugName + "@" + mktName
					enabled, hasCfg := enabledMap[extKey]
					if !includeDisabled && (!hasCfg || !enabled) {
						continue
					}

					verDir, verName := pickCodexCacheVersionDir(plugPath)
					if verDir == "" {
						continue
					}
					pkg, dErr := DetectPackage(verDir, nil)
					if dErr != nil || pkg == nil {
						continue
					}
					ver := pkg.Version
					if ver == "" || ver == "0.1.0" {
						if verName != "" && verName != "latest" {
							ver = verName
						}
					}
					instID, status := resolveInstallStatus(installed, corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_CODEX, extKey, ver, verName)
					out = append(out, Candidate{
						Ecosystem:         corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_CODEX,
						SourceKind:        corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_CODEX_CACHE,
						ExternalKey:       extKey,
						Name:              plugName,
						DisplayName:       pkg.DisplayName,
						Version:           ver,
						Description:       pkg.Description,
						MarketplaceName:   mktName,
						SourceLocation:    verDir,
						SourceRevision:    verName,
						EnabledInOrigin:   enabled,
						InstalledPluginID: instID,
						InstallStatus:     status,
					})
				}
			}
		}
	}

	// 兼容扫描 ${CODEX_HOME:-~/.codex}/{pets,avatars}/* 静态精灵图集目录（design/0091）。
	seenPetSlugs := make(map[string]struct{})
	for _, sub := range []string{"pets", "avatars"} {
		petContainer := filepath.Join(codexRoot, sub)
		entries, err := os.ReadDir(petContainer)
		if err != nil {
			continue
		}
		for _, ent := range entries {
			if strings.HasPrefix(ent.Name(), ".") {
				continue
			}
			petDir := filepath.Join(petContainer, ent.Name())
			pet, pErr := DetectCodexPetDir(petDir)
			if pErr != nil || pet == nil {
				continue
			}
			slug := sanitizeSlug(pet.ID)
			if _, dup := seenPetSlugs[slug]; dup {
				continue
			}
			seenPetSlugs[slug] = struct{}{}
			extKey := slug + "@codex-" + sub
			instID, status := resolveInstallStatus(installed, corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_CODEX, extKey, pet.Version, "")
			out = append(out, Candidate{
				Ecosystem:         corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_CODEX,
				SourceKind:        corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_CODEX_CACHE,
				ExternalKey:       extKey,
				Name:              slug,
				DisplayName:       pet.DisplayName,
				Version:           pet.Version,
				Description:       pet.Description,
				MarketplaceName:   "codex-" + sub,
				SourceLocation:    petDir,
				EnabledInOrigin:   true,
				InstalledPluginID: instID,
				InstallStatus:     status,
			})
		}
	}
	return out, warnings
}

func resolveCodexHomeForScan(home string) string {
	defaultDir := filepath.Join(home, ".codex")
	envCodex := strings.TrimSpace(os.Getenv("CODEX_HOME"))
	if envCodex == "" || !filepath.IsAbs(envCodex) {
		return defaultDir
	}
	cleanEnv := filepath.Clean(envCodex)
	cleanHome := filepath.Clean(home)
	if osHome, err := os.UserHomeDir(); err == nil && filepath.Clean(osHome) == cleanHome {
		return cleanEnv
	}
	if rel, err := filepath.Rel(cleanHome, cleanEnv); err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return cleanEnv
	}
	return defaultDir
}

func pickCodexCacheVersionDir(pluginCacheRoot string) (dir string, version string) {
	entries, err := os.ReadDir(pluginCacheRoot)
	if err != nil {
		return "", ""
	}
	var dirs []os.DirEntry
	for _, ent := range entries {
		if !ent.IsDir() || strings.HasPrefix(ent.Name(), ".") {
			continue
		}
		dirs = append(dirs, ent)
	}
	if len(dirs) == 0 {
		return "", ""
	}
	// 优先选择具体版本号目录（跳过仅作指针的 latest），按名称逆序取最新版本。
	sort.Slice(dirs, func(i, j int) bool {
		return dirs[i].Name() > dirs[j].Name()
	})
	for _, d := range dirs {
		if d.Name() != "latest" {
			return filepath.Join(pluginCacheRoot, d.Name()), d.Name()
		}
	}
	return filepath.Join(pluginCacheRoot, dirs[0].Name()), dirs[0].Name()
}

// loadCodexEnabledPlugins 以纯标准库轻量扫描 `~/.codex/config.toml` 的 `[plugins."..."]` 分段。
func loadCodexEnabledPlugins(tomlPath string) map[string]bool {
	out := make(map[string]bool)
	if !isRegularFileNoSymlink(tomlPath) {
		return out
	}
	raw, err := os.ReadFile(tomlPath)
	if err != nil {
		return out
	}
	currentKey := ""
	for _, rawLine := range strings.Split(strings.ReplaceAll(string(raw), "\r\n", "\n"), "\n") {
		line := strings.TrimSpace(rawLine)
		if idx := strings.IndexByte(line, '#'); idx >= 0 {
			line = strings.TrimSpace(line[:idx])
		}
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			section := strings.TrimSpace(line[1 : len(line)-1])
			currentKey = parseCodexPluginSectionName(section)
			continue
		}
		if currentKey == "" {
			continue
		}
		eq := strings.IndexByte(line, '=')
		if eq <= 0 {
			continue
		}
		k := strings.TrimSpace(line[:eq])
		v := strings.TrimSpace(line[eq+1:])
		if k == "enabled" {
			out[currentKey] = strings.EqualFold(v, "true")
		}
	}
	return out
}

func parseCodexPluginSectionName(section string) string {
	if !strings.HasPrefix(section, "plugins.") {
		return ""
	}
	rest := strings.TrimSpace(strings.TrimPrefix(section, "plugins."))
	if len(rest) >= 2 && ((rest[0] == '"' && rest[len(rest)-1] == '"') || (rest[0] == '\'' && rest[len(rest)-1] == '\'')) {
		return rest[1 : len(rest)-1]
	}
	return rest
}

func splitPluginSelector(sel string) (name, marketplace string) {
	s := strings.TrimSpace(sel)
	if idx := strings.IndexByte(s, '@'); idx >= 0 {
		return strings.TrimSpace(s[:idx]), strings.TrimSpace(s[idx+1:])
	}
	return s, ""
}
