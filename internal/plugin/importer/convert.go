package importer

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 外部资产探测、兼容矩阵构建与环境变量提取
// ==============================

const maxMappedCommandBytes = 256 * 1024

var (
	envExprRegex     = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}`)
	reservedPrefixes = []string{"verdor-", "core-", "builtin-", "system-"}
)

// InspectResolvedSource 将已解析的插件源（或市场目录）转换为只读 [Inspection] 报告（默认中文兼容）。
func InspectResolvedSource(
	res *ResolvedSource,
	existingPluginsDir string,
	loadSecretsFn func(pluginID string) (map[string]string, error),
) (*Inspection, error) {
	return InspectResolvedSourceLocalized(res, existingPluginsDir, loadSecretsFn, i18n.LocaleZhCN)
}

// InspectResolvedSourceLocalized 按目标 locale 将已解析的插件源转换为只读 [Inspection] 报告。
func InspectResolvedSourceLocalized(
	res *ResolvedSource,
	existingPluginsDir string,
	loadSecretsFn func(pluginID string) (map[string]string, error),
	locale string,
) (*Inspection, error) {
	loc := i18n.ResolveLocale(locale)
	if res == nil {
		return nil, fmt.Errorf("resolved source is nil")
	}

	// 若尚未选择市场中的具体插件，返回市场条目列表供客户端二次选择。
	if res.PluginDir == "" && res.Catalog != nil {
		entries := make([]Candidate, 0, len(res.Catalog.Entries))
		installedIdx := loadInstalledImportIndex(existingPluginsDir)
		for _, e := range res.Catalog.Entries {
			extKey := e.Name
			if res.Catalog.Name != "" {
				extKey = e.Name + "@" + res.Catalog.Name
			}
			instID, status := resolveInstallStatus(installedIdx, res.Catalog.Ecosystem, extKey, e.Version, "")
			entries = append(entries, Candidate{
				Ecosystem:         res.Catalog.Ecosystem,
				SourceKind:        res.SourceKind,
				ExternalKey:       extKey,
				Name:              e.Name,
				DisplayName:       utility.FirstNonBlank(e.DisplayName, e.Name),
				Version:           utility.FirstNonBlank(e.Version, "0.1.0"),
				Description:       e.Description,
				MarketplaceName:   res.Catalog.Name,
				SourceLocation:    res.Location,
				SourceRevision:    res.SourceRevision,
				InstalledPluginID: instID,
				InstallStatus:     status,
			})
		}
		return &Inspection{
			Ecosystem:          res.Catalog.Ecosystem,
			SourceKind:         res.SourceKind,
			DisplayName:        utility.FirstNonBlank(res.Catalog.Name, "Plugin Marketplace"),
			MarketplaceName:    res.Catalog.Name,
			SourceLocation:     res.Location,
			SourceRevision:     res.SourceRevision,
			MarketplaceEntries: entries,
		}, nil
	}

	pkg, err := DetectPackage(res.PluginDir, res.FallbackEntry)
	if err != nil {
		return nil, err
	}

	extKey := pkg.Name
	if res.MarketplaceName != "" {
		extKey = pkg.Name + "@" + res.MarketplaceName
	}

	suggestedID := SuggestPluginID(pkg.Name, pkg.Ecosystem, extKey, existingPluginsDir)
	var existingSecrets map[string]string
	if loadSecretsFn != nil {
		existingSecrets, _ = loadSecretsFn(suggestedID)
	}

	ins := &Inspection{
		Ecosystem:         pkg.Ecosystem,
		SourceKind:        res.SourceKind,
		SuggestedPluginID: suggestedID,
		DisplayName:       pkg.DisplayName,
		Version:           pkg.Version,
		Description:       pkg.Description,
		ExternalKey:       extKey,
		MarketplaceName:   res.MarketplaceName,
		SourceLocation:    res.Location,
		SourceRevision:    res.SourceRevision,
		resolvedDir:       pkg.RootDir,
	}

	// 1. 图标资源与 README 文档（可选）
	if pkg.IconRelPath != "" {
		if absIcon, rErr := resolveSafeSubfile(pkg.RootDir, pkg.IconRelPath); rErr == nil {
			_ = absIcon
			ins.iconRelSrc = filepath.ToSlash(filepath.Clean(pkg.IconRelPath))
		}
	}
	if readmeRel, readmeBody := detectPackageReadme(pkg.RootDir); readmeRel != "" {
		ins.ReadmeRelPath = readmeRel
		ins.ReadmeMarkdown = readmeBody
	}

	// 1.5 Codex 静态精灵图集包（design/0091）：转换为标准 ui.window@v1 + ui.sdui@v1 声明式资产包。
	if pkg.CodexPet != nil {
		ins.codexPet = pkg.CodexPet
		ins.BundleComponents = append(ins.BundleComponents, BundleComponent{
			Kind:        "window",
			Name:        "mascot",
			Description: pkg.CodexPet.Description,
			RelPath:     "ui/" + pkg.CodexPet.SpritesheetFile,
			SupportMode: "native",
		})
		ins.Compatibility = append(ins.Compatibility, CompatEntryWithStatus{
			AssetKind: "window",
			Name:      "mascot",
			Target:    "ui/" + pkg.CodexPet.SpritesheetFile,
			Status:    corev1.ImportCompatibilityStatus_IMPORT_COMPATIBILITY_STATUS_SUPPORTED,
			Note:      fmt.Sprintf("Codex sprite v%d (%dx%d)", pkg.CodexPet.SpriteVersion, pkg.CodexPet.ImageWidth, pkg.CodexPet.ImageHeight),
		})
	}

	// 2. Skills 扫描（保留插件原始相对技能目录与组件描述）
	seenSkills := make(map[string]struct{})
	seenSkillDirs := make(map[string]struct{})
	for _, rel := range pkg.SkillRelPaths {
		dir, rErr := resolveSafeSubdir(pkg.RootDir, rel)
		if rErr != nil {
			continue
		}
		cleanRelDir := strings.TrimPrefix(filepath.ToSlash(filepath.Clean(rel)), "./")
		if cleanRelDir == "" || cleanRelDir == "." {
			cleanRelDir = "skills"
		}
		entries, dErr := os.ReadDir(dir)
		if dErr != nil {
			continue
		}
		dirHasSkill := false
		for _, ent := range entries {
			if strings.HasPrefix(ent.Name(), ".") {
				continue
			}
			skillDir := filepath.Join(dir, ent.Name())
			if st, lErr := os.Lstat(skillDir); lErr != nil || st.Mode()&os.ModeSymlink != 0 || !st.IsDir() {
				continue
			}
			skillDoc := filepath.Join(skillDir, "SKILL.md")
			if !isRegularFileNoSymlink(skillDoc) {
				continue
			}
			if _, dup := seenSkills[ent.Name()]; dup {
				continue
			}
			seenSkills[ent.Name()] = struct{}{}
			dirHasSkill = true
			skillDesc := ""
			if rawDoc, readErr := os.ReadFile(skillDoc); readErr == nil && len(rawDoc) <= maxMappedCommandBytes {
				skillDesc = extractFrontmatterOrSummary(string(rawDoc))
			}
			relDoc := filepath.ToSlash(filepath.Join(cleanRelDir, ent.Name(), "SKILL.md"))
			ins.skillSources = append(ins.skillSources, skillDirSource{
				SkillName: ent.Name(),
				SrcDir:    skillDir,
			})
			ins.BundleComponents = append(ins.BundleComponents, BundleComponent{
				Kind:        "skill",
				Name:        ent.Name(),
				Description: skillDesc,
				RelPath:     relDoc,
				SupportMode: "native",
			})
			ins.Compatibility = append(ins.Compatibility, CompatEntryWithStatus{
				AssetKind: "skill",
				Name:      ent.Name(),
				Target:    relDoc,
				Status:    corev1.ImportCompatibilityStatus_IMPORT_COMPATIBILITY_STATUS_SUPPORTED,
				Note:      i18n.T(loc, "plugin.importer_compat_skill", nil),
			})
		}
		if dirHasSkill {
			if _, dup := seenSkillDirs[cleanRelDir]; !dup {
				seenSkillDirs[cleanRelDir] = struct{}{}
				ins.skillRelDirs = append(ins.skillRelDirs, cleanRelDir)
			}
		}
	}

	// 3. Commands 整包原生保留（不再降级改写为 mapped-commands 零散技能，避免污染技能列表）
	for _, rel := range pkg.CommandRelPaths {
		dir, rErr := resolveSafeSubdir(pkg.RootDir, rel)
		if rErr != nil {
			continue
		}
		cleanRelDir := strings.TrimPrefix(filepath.ToSlash(filepath.Clean(rel)), "./")
		if cleanRelDir == "" || cleanRelDir == "." {
			cleanRelDir = "commands"
		}
		entries, dErr := os.ReadDir(dir)
		if dErr != nil {
			continue
		}
		for _, ent := range entries {
			name := ent.Name()
			if ent.IsDir() || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") || strings.HasSuffix(name, ".tmpl") || !strings.HasSuffix(strings.ToLower(name), ".md") {
				continue
			}
			cmdPath := filepath.Join(dir, name)
			if !isRegularFileNoSymlink(cmdPath) {
				continue
			}
			raw, rErr := os.ReadFile(cmdPath)
			if rErr != nil || len(raw) > maxMappedCommandBytes {
				continue
			}
			cmdBase := strings.TrimSuffix(name, filepath.Ext(name))
			desc := extractFrontmatterOrSummary(string(raw))
			relCmd := filepath.ToSlash(filepath.Join(cleanRelDir, name))
			ins.BundleComponents = append(ins.BundleComponents, BundleComponent{
				Kind:        "command",
				Name:        cmdBase,
				Description: desc,
				RelPath:     relCmd,
				SupportMode: "native_only",
			})
			ins.Compatibility = append(ins.Compatibility, CompatEntryWithStatus{
				AssetKind: "command",
				Name:      cmdBase,
				Target:    relCmd,
				Status:    corev1.ImportCompatibilityStatus_IMPORT_COMPATIBILITY_STATUS_PRESERVED,
				Note:      i18n.T(loc, "plugin.importer_compat_command", nil),
			})
		}
	}

	// 4. Agents 整包原生保留与元信息记录
	for _, rel := range pkg.AgentRelPaths {
		dir, rErr := resolveSafeSubdir(pkg.RootDir, rel)
		if rErr != nil {
			continue
		}
		cleanRelDir := strings.TrimPrefix(filepath.ToSlash(filepath.Clean(rel)), "./")
		if cleanRelDir == "" || cleanRelDir == "." {
			cleanRelDir = "agents"
		}
		entries, dErr := os.ReadDir(dir)
		if dErr != nil {
			continue
		}
		for _, ent := range entries {
			name := ent.Name()
			if ent.IsDir() || strings.HasPrefix(name, ".") || strings.HasSuffix(name, ".tmpl") || !strings.HasSuffix(strings.ToLower(name), ".md") {
				continue
			}
			agentPath := filepath.Join(dir, name)
			if !isRegularFileNoSymlink(agentPath) {
				continue
			}
			raw, _ := os.ReadFile(agentPath)
			agentName := strings.TrimSuffix(name, filepath.Ext(name))
			desc := extractFrontmatterOrSummary(string(raw))
			relAgent := filepath.ToSlash(filepath.Join(cleanRelDir, name))
			ins.agentFiles = append(ins.agentFiles, preservedAgentFile{
				Name:        agentName,
				RelFile:     relAgent,
				SrcPath:     agentPath,
				Description: desc,
			})
			ins.BundleComponents = append(ins.BundleComponents, BundleComponent{
				Kind:        "agent",
				Name:        agentName,
				Description: desc,
				RelPath:     relAgent,
				SupportMode: "native_only",
			})
			ins.Compatibility = append(ins.Compatibility, CompatEntryWithStatus{
				AssetKind: "agent",
				Name:      agentName,
				Target:    relAgent,
				Status:    corev1.ImportCompatibilityStatus_IMPORT_COMPATIBILITY_STATUS_PRESERVED,
				Note:      i18n.T(loc, "plugin.importer_compat_agent", nil),
			})
		}
	}

	// 5. MCP 服务器解析与环境变量需求收集
	mcpServers, mcpErr := parsePackageMCPServers(pkg)
	if mcpErr != nil {
		ins.Compatibility = append(ins.Compatibility, CompatEntryWithStatus{
			AssetKind: "mcp",
			Name:      ".mcp.json",
			Status:    corev1.ImportCompatibilityStatus_IMPORT_COMPATIBILITY_STATUS_SKIPPED,
			Note:      i18n.T(loc, "plugin.importer_compat_mcp_parse_err", map[string]string{"error": mcpErr.Error()}),
		})
	} else {
		ins.rawMcpServers = mcpServers
		envIndex := make(map[string]*EnvRequirement)
		for _, srv := range mcpServers {
			srvID := buildNamespacedMcpServerID(suggestedID, srv.OrigName)
			preview := McpPreview{
				ID:                    srvID,
				Name:                  srv.OrigName,
				Transport:             srv.Transport,
				Command:               srv.Command,
				Args:                  append([]string(nil), srv.Args...),
				Cwd:                   srv.Cwd,
				URL:                   srv.URL,
				Headers:               cloneNonEmptyMap(srv.Headers),
				Env:                   cloneNonEmptyMap(srv.Env),
				StartupTimeoutSec:     srv.StartupTimeoutSec,
				ToolTimeoutSec:        srv.ToolTimeoutSec,
				ToolApprovalOverrides: cloneNonEmptyMap(srv.ToolApprovalOverrides),
				HasStdioCommand:       srv.Transport == "stdio",
			}
			ins.McpServers = append(ins.McpServers, preview)
			mcpDesc := srv.URL
			if srv.Transport == "stdio" {
				mcpDesc = strings.TrimSpace(srv.Command + " " + strings.Join(srv.Args, " "))
			}
			ins.BundleComponents = append(ins.BundleComponents, BundleComponent{
				Kind:        "mcp",
				Name:        srv.OrigName,
				Description: mcpDesc,
				RelPath:     ".mcp.json",
				SupportMode: "bridged",
			})
			ins.Compatibility = append(ins.Compatibility, CompatEntryWithStatus{
				AssetKind: "mcp",
				Name:      srv.OrigName,
				Target:    "mcpServers." + srvID,
				Status:    corev1.ImportCompatibilityStatus_IMPORT_COMPATIBILITY_STATUS_SUPPORTED,
				Note:      i18n.T(loc, "plugin.importer_compat_mcp_bridged", map[string]string{"transport": srv.Transport}),
			})
			collectEnvRequirementsFromMcp(srv, existingSecrets, envIndex)
		}
		var envNames []string
		for k := range envIndex {
			envNames = append(envNames, k)
		}
		sort.Strings(envNames)
		for _, k := range envNames {
			ins.EnvRequirements = append(ins.EnvRequirements, *envIndex[k])
		}
	}

	// 6. 整包保留的原生扩展面（Hooks / LSP / Apps / UserConfig / Workflows）
	if pkg.HasInlineHooks || isRegularFileNoSymlink(filepath.Join(pkg.RootDir, "hooks", "hooks.json")) || isDirExists(filepath.Join(pkg.RootDir, "hooks")) {
		ins.hasHooks = true
		hookNames := discoverHookNames(pkg.RootDir)
		if len(hookNames) == 0 {
			hookNames = []string{"hooks"}
		}
		for _, hn := range hookNames {
			ins.BundleComponents = append(ins.BundleComponents, BundleComponent{
				Kind:        "hook",
				Name:        hn,
				Description: i18n.T(loc, "plugin.importer_desc_hooks", nil),
				RelPath:     "hooks/hooks.json",
				SupportMode: "native_only",
			})
		}
		ins.Compatibility = append(ins.Compatibility, CompatEntryWithStatus{
			AssetKind: "hooks",
			Name:      "hooks",
			Target:    "hooks/",
			Status:    corev1.ImportCompatibilityStatus_IMPORT_COMPATIBILITY_STATUS_PRESERVED,
			Note:      i18n.T(loc, "plugin.importer_compat_hooks", nil),
		})
	}
	if pkg.HasLspInline || isRegularFileNoSymlink(filepath.Join(pkg.RootDir, ".lsp.json")) {
		ins.BundleComponents = append(ins.BundleComponents, BundleComponent{
			Kind:        "lsp",
			Name:        "lspServers",
			Description: i18n.T(loc, "plugin.importer_desc_lsp", nil),
			RelPath:     ".lsp.json",
			SupportMode: "native_only",
		})
		ins.Compatibility = append(ins.Compatibility, CompatEntryWithStatus{
			AssetKind: "lsp",
			Name:      "lspServers",
			Target:    ".lsp.json",
			Status:    corev1.ImportCompatibilityStatus_IMPORT_COMPATIBILITY_STATUS_PRESERVED,
			Note:      i18n.T(loc, "plugin.importer_compat_lsp", nil),
		})
	}
	if pkg.HasAppsField || isRegularFileNoSymlink(filepath.Join(pkg.RootDir, ".app.json")) {
		ins.BundleComponents = append(ins.BundleComponents, BundleComponent{
			Kind:        "app",
			Name:        ".app.json",
			Description: i18n.T(loc, "plugin.importer_desc_apps", nil),
			RelPath:     ".app.json",
			SupportMode: "native_only",
		})
		ins.Compatibility = append(ins.Compatibility, CompatEntryWithStatus{
			AssetKind: "apps",
			Name:      ".app.json",
			Target:    ".app.json",
			Status:    corev1.ImportCompatibilityStatus_IMPORT_COMPATIBILITY_STATUS_PRESERVED,
			Note:      i18n.T(loc, "plugin.importer_compat_apps", nil),
		})
	}
	if pkg.HasUserConfig {
		ins.Compatibility = append(ins.Compatibility, CompatEntryWithStatus{
			AssetKind: "user_config",
			Name:      "userConfig",
			Status:    corev1.ImportCompatibilityStatus_IMPORT_COMPATIBILITY_STATUS_SKIPPED,
			Note:      i18n.T(loc, "plugin.importer_compat_user_config", nil),
		})
	}
	if pkg.HasWorkflows || isDirExists(filepath.Join(pkg.RootDir, "workflows")) {
		ins.Compatibility = append(ins.Compatibility, CompatEntryWithStatus{
			AssetKind: "workflows",
			Name:      "workflows",
			Status:    corev1.ImportCompatibilityStatus_IMPORT_COMPATIBILITY_STATUS_PRESERVED,
			Note:      i18n.T(loc, "plugin.importer_compat_workflows", nil),
		})
	}

	// 7. 计算是否需要用户执行确认
	var reasons []string
	for _, m := range ins.McpServers {
		if m.HasStdioCommand {
			reasons = append(reasons, i18n.T(loc, "plugin.importer_approval_stdio_mcp", map[string]string{"name": m.Name, "command": m.Command}))
		}
	}
	if ins.hasHooks {
		reasons = append(reasons, i18n.T(loc, "plugin.importer_approval_hooks", nil))
	}
	if isDirExists(filepath.Join(pkg.RootDir, "scripts")) {
		reasons = append(reasons, i18n.T(loc, "plugin.importer_approval_scripts", nil))
	}
	if len(ins.EnvRequirements) > 0 {
		reasons = append(reasons, i18n.T(loc, "plugin.importer_approval_env", map[string]string{"count": strconv.Itoa(len(ins.EnvRequirements))}))
	}
	if len(reasons) > 0 {
		ins.RequiresExecutionApproval = true
		ins.ApprovalSummary = strings.Join(reasons, i18n.T(loc, "plugin.importer_approval_sep", nil))
	}
	return ins, nil
}

// SuggestPluginID 按 Verdor 插件 ID 规则归一化名称，避开官方保留前缀与已有异源插件冲突。
func SuggestPluginID(rawName string, eco corev1.ExternalPluginEcosystem, externalKey, pluginsDir string) string {
	base := sanitizePluginID(rawName)
	for _, prefix := range reservedPrefixes {
		if strings.HasPrefix(base, prefix) {
			base = sanitizePluginID("ext-" + base)
			break
		}
	}
	if !hasDifferentPluginConflict(pluginsDir, base, eco, externalKey) {
		return base
	}
	suffix := "-ext"
	switch eco {
	case corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_CLAUDE_CODE:
		suffix = "-claude"
	case corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_CODEX:
		suffix = "-codex"
	}
	candidate := truncatePluginID(base, suffix)
	if !hasDifferentPluginConflict(pluginsDir, candidate, eco, externalKey) {
		return candidate
	}
	for i := 2; i < 100; i++ {
		alt := truncatePluginID(base, fmt.Sprintf("%s-%d", suffix, i))
		if !hasDifferentPluginConflict(pluginsDir, alt, eco, externalKey) {
			return alt
		}
	}
	return candidate
}

// ==============================
// 私有 MCP / Markdown / 安全路径解析辅助
// ==============================

func parsePackageMCPServers(pkg *DetectedPackage) ([]parsedMcpServer, error) {
	var configs []json.RawMessage
	if isRegularFileNoSymlink(filepath.Join(pkg.RootDir, ".mcp.json")) {
		raw, err := os.ReadFile(filepath.Join(pkg.RootDir, ".mcp.json"))
		if err != nil {
			return nil, err
		}
		configs = append(configs, raw)
	}

	trimmed := bytes.TrimSpace(pkg.McpConfigValue)
	if len(trimmed) > 0 && string(trimmed) != "null" {
		var relPath string
		if json.Unmarshal(trimmed, &relPath) == nil && strings.TrimSpace(relPath) != "" {
			if p, rErr := resolveSafeSubfile(pkg.RootDir, relPath); rErr == nil {
				if filepath.Base(p) != ".mcp.json" {
					if raw, rErr2 := os.ReadFile(p); rErr2 == nil {
						configs = append(configs, raw)
					}
				}
			}
		} else if trimmed[0] == '{' {
			configs = append(configs, trimmed)
		}
	}

	var out []parsedMcpServer
	seen := make(map[string]struct{})
	for _, raw := range configs {
		var top map[string]json.RawMessage
		if err := json.Unmarshal(raw, &top); err != nil {
			return nil, err
		}
		srvMap := top
		if wrapped, ok := top["mcpServers"]; ok {
			var inner map[string]json.RawMessage
			if err := json.Unmarshal(wrapped, &inner); err == nil {
				srvMap = inner
			}
		}
		var names []string
		for k := range srvMap {
			if strings.HasPrefix(k, "$") {
				continue
			}
			names = append(names, k)
		}
		sort.Strings(names)
		for _, name := range names {
			if _, dup := seen[name]; dup {
				continue
			}
			var entry struct {
				Type              string            `json:"type"`
				Command           string            `json:"command"`
				Args              []string          `json:"args"`
				Cwd               string            `json:"cwd"`
				URL               string            `json:"url"`
				Headers           map[string]string `json:"headers"`
				Env               map[string]string `json:"env"`
				EnvVars           []string          `json:"env_vars"`
				StartupTimeoutSec int               `json:"startup_timeout_sec"`
				ToolTimeoutSec    int               `json:"tool_timeout_sec"`
				Tools             map[string]struct {
					ApprovalMode string `json:"approval_mode"`
				} `json:"tools"`
			}
			if uErr := json.Unmarshal(srvMap[name], &entry); uErr != nil {
				continue
			}
			transport := strings.ToLower(strings.TrimSpace(entry.Type))
			if transport == "" {
				if strings.TrimSpace(entry.URL) != "" {
					transport = "http"
				} else if strings.TrimSpace(entry.Command) != "" {
					transport = "stdio"
				}
			}
			if transport == "streamable_http" || transport == "streamable-http" {
				transport = "http"
			}
			if transport != "stdio" && transport != "http" && transport != "sse" {
				continue
			}
			overrides := make(map[string]string)
			for tName, tCfg := range entry.Tools {
				mode := strings.ToLower(strings.TrimSpace(tCfg.ApprovalMode))
				if mode == "prompt" || mode == "approve" {
					overrides[tName] = mode
				}
			}
			seen[name] = struct{}{}
			out = append(out, parsedMcpServer{
				OrigName:              name,
				Transport:             transport,
				Command:               strings.TrimSpace(entry.Command),
				Args:                  entry.Args,
				Cwd:                   strings.TrimSpace(entry.Cwd),
				URL:                   strings.TrimSpace(entry.URL),
				Headers:               entry.Headers,
				Env:                   entry.Env,
				EnvVars:               entry.EnvVars,
				StartupTimeoutSec:     entry.StartupTimeoutSec,
				ToolTimeoutSec:        entry.ToolTimeoutSec,
				ToolApprovalOverrides: overrides,
			})
		}
	}
	return out, nil
}

func collectEnvRequirementsFromMcp(srv parsedMcpServer, existingSecrets map[string]string, acc map[string]*EnvRequirement) {
	record := func(name string, required bool, def string) {
		req, ok := acc[name]
		if !ok {
			_, hasSaved := existingSecrets[name]
			req = &EnvRequirement{
				Name:         name,
				Required:     required,
				DefaultValue: def,
				IsSet:        hasSaved && strings.TrimSpace(existingSecrets[name]) != "",
			}
			acc[name] = req
		} else {
			if required {
				req.Required = true
			}
			if req.DefaultValue == "" && def != "" {
				req.DefaultValue = def
			}
		}
		if !slices.Contains(req.ReferencedBy, srv.OrigName) {
			req.ReferencedBy = append(req.ReferencedBy, srv.OrigName)
		}
	}

	scanStr := func(s string) {
		for _, m := range envExprRegex.FindAllStringSubmatch(s, -1) {
			if len(m) < 2 {
				continue
			}
			varName := m[1]
			if varName == "CLAUDE_PLUGIN_ROOT" || varName == "CODEX_PLUGIN_ROOT" || strings.HasPrefix(varName, "SECRET:") {
				continue
			}
			hasDefault := strings.Contains(m[0], ":-")
			def := ""
			if len(m) >= 3 {
				def = m[2]
			}
			record(varName, !hasDefault, def)
		}
	}

	scanStr(srv.Command)
	for _, a := range srv.Args {
		scanStr(a)
	}
	scanStr(srv.URL)
	for _, v := range srv.Headers {
		scanStr(v)
	}
	for _, v := range srv.Env {
		scanStr(v)
	}
	for _, ev := range srv.EnvVars {
		name := strings.TrimSpace(ev)
		if name == "" || name == "PATH" || name == "HOME" || name == "USERPROFILE" || name == "XDG_CACHE_HOME" || name == "LOCALAPPDATA" {
			continue
		}
		record(name, false, "")
	}
}

func buildNamespacedMcpServerID(pluginID, origServerName string) string {
	slug := strings.ToLower(strings.TrimSpace(origServerName))
	var b strings.Builder
	lastDash := false
	for _, r := range slug {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
			lastDash = false
		} else if !lastDash {
			b.WriteByte('-')
			lastDash = true
		}
	}
	cleanSlug := strings.Trim(b.String(), "-")
	if cleanSlug == "" {
		cleanSlug = "server"
	}
	id := "p-" + pluginID + "-" + cleanSlug
	if len(id) > 64 {
		id = strings.TrimRight(id[:64], "-")
	}
	return id
}

func convertCommandToSkillMarkdown(pluginName, cmdName, skillSlug, raw string) (string, string) {
	trimmed := strings.TrimPrefix(raw, "\uFEFF")
	norm := strings.ReplaceAll(trimmed, "\r\n", "\n")
	desc := ""
	body := norm
	if strings.HasPrefix(strings.TrimSpace(norm), "---") {
		lines := strings.Split(norm, "\n")
		for i := 1; i < len(lines); i++ {
			t := strings.TrimSpace(lines[i])
			if t == "---" || t == "..." {
				for _, fl := range lines[1:i] {
					if idx := strings.IndexByte(fl, ':'); idx > 0 {
						k := strings.ToLower(strings.TrimSpace(fl[:idx]))
						if k == "description" {
							desc = strings.Trim(strings.TrimSpace(fl[idx+1:]), `"'`)
						}
					}
				}
				body = strings.Join(lines[i+1:], "\n")
				break
			}
		}
	}
	if desc == "" {
		desc = extractMarkdownSummary(body)
	}
	if desc == "" {
		desc = fmt.Sprintf("外部插件 %s 映射命令 /%s:%s", pluginName, pluginName, cmdName)
	}
	desc = strings.ReplaceAll(desc, "\n", " ")
	if len([]rune(desc)) > 220 {
		runes := []rune(desc)
		desc = string(runes[:217]) + "..."
	}

	rendered := fmt.Sprintf("---\nname: %s\ndescription: %q\n---\n\n> 来源说明：本技能由外部插件 `%s` 的 Slash 命令 `/%s:%s` 降级转换；命令中的 `$ARGUMENTS` 参数请直接从当前用户对话诉求提取。\n\n%s\n",
		skillSlug, desc, pluginName, pluginName, cmdName, strings.TrimSpace(body))
	return desc, rendered
}

func extractMarkdownSummary(content string) string {
	norm := strings.ReplaceAll(strings.TrimPrefix(content, "\uFEFF"), "\r\n", "\n")
	lines := strings.Split(norm, "\n")
	start := 0
	if len(lines) > 0 && strings.TrimSpace(lines[0]) == "---" {
		for i := 1; i < len(lines); i++ {
			if t := strings.TrimSpace(lines[i]); t == "---" || t == "..." {
				start = i + 1
				break
			}
		}
	}
	for _, line := range lines[start:] {
		t := strings.TrimSpace(line)
		if t == "" || strings.HasPrefix(t, "#") {
			continue
		}
		return t
	}
	return ""
}

func sanitizePluginID(raw string) string {
	s := sanitizeSlug(raw)
	if len(s) == 0 || s[0] < 'a' || s[0] > 'z' {
		s = "ext-" + s
	}
	if len(s) < 2 {
		s = s + "-p"
	}
	if len(s) > 48 {
		s = strings.TrimRight(s[:48], "-")
		if len(s) < 2 {
			s = "ext-plugin"
		}
	}
	return s
}

func truncatePluginID(base, suffix string) string {
	maxBase := 48 - len(suffix)
	if maxBase < 2 {
		maxBase = 2
	}
	b := base
	if len(b) > maxBase {
		b = strings.TrimRight(b[:maxBase], "-")
	}
	if len(b) == 0 || b[0] < 'a' || b[0] > 'z' {
		b = "p"
	}
	return b + suffix
}

func sanitizeSlug(raw string) string {
	lower := strings.ToLower(strings.TrimSpace(raw))
	var b strings.Builder
	lastDash := false
	for _, r := range lower {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
			lastDash = false
		} else if !lastDash {
			b.WriteByte('-')
			lastDash = true
		}
	}
	return strings.Trim(b.String(), "-")
}

func hasDifferentPluginConflict(pluginsDir, pluginID string, eco corev1.ExternalPluginEcosystem, externalKey string) bool {
	if strings.TrimSpace(pluginsDir) == "" {
		return false
	}
	target := filepath.Join(pluginsDir, pluginID)
	if _, err := os.Lstat(target); os.IsNotExist(err) {
		return false
	}
	origin, err := LoadImportOrigin(target)
	if err != nil || origin == nil {
		return true
	}
	return origin.Ecosystem != EcosystemString(eco) || origin.ExternalKey != externalKey
}

// resolveImportPath 保留导入器更严格的双点前缀限制，包括 ..name。
func resolveImportPath(rootDir, rel string) (string, bool) {
	cleaned := filepath.Clean(strings.TrimSpace(rel))
	if cleaned == "" || filepath.IsAbs(cleaned) || strings.HasPrefix(cleaned, "..") {
		return "", false
	}
	abs := filepath.Join(rootDir, cleaned)
	relCheck, err := filepath.Rel(rootDir, abs)
	return abs, err == nil && !strings.HasPrefix(relCheck, "..")
}

func resolveSafeSubdir(rootDir, rel string) (string, error) {
	abs, ok := resolveImportPath(rootDir, rel)
	if !ok {
		return "", fmt.Errorf("relative path %q escapes root", rel)
	}
	st, err := os.Lstat(abs)
	if err != nil || st.Mode()&os.ModeSymlink != 0 || !st.IsDir() {
		return "", fmt.Errorf("directory %q unavailable or symlink", rel)
	}
	return abs, nil
}

func resolveSafeSubfile(rootDir, rel string) (string, error) {
	abs, ok := resolveImportPath(rootDir, rel)
	if !ok {
		return "", fmt.Errorf("relative file %q escapes root", rel)
	}
	if !isRegularFileNoSymlink(abs) {
		return "", fmt.Errorf("file %q unavailable or symlink", rel)
	}
	return abs, nil
}

func cloneNonEmptyMap(src map[string]string) map[string]string {
	if len(src) == 0 {
		return nil
	}
	return maps.Clone(src)
}

// InspectBundleDir 对磁盘上的已安装或本地插件目录执行轻量只读探测，返回包内全部组件清单与可选 README 相对路径。
func InspectBundleDir(pluginDir string) ([]BundleComponent, string) {
	pkg, err := DetectPackage(pluginDir, nil)
	if err != nil || pkg == nil {
		readmeRel, _ := detectPackageReadme(pluginDir)
		return nil, readmeRel
	}
	ins, err := InspectResolvedSource(&ResolvedSource{
		SourceKind: corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_LOCAL_PATH,
		Location:   pluginDir,
		PluginDir:  pluginDir,
	}, "", nil)
	if err != nil || ins == nil {
		readmeRel, _ := detectPackageReadme(pluginDir)
		return nil, readmeRel
	}
	return ins.BundleComponents, ins.ReadmeRelPath
}

func detectPackageReadme(rootDir string) (string, string) {
	for _, name := range []string{"README.md", "readme.md", "OVERVIEW.md", "overview.md"} {
		full := filepath.Join(rootDir, name)
		if !isRegularFileNoSymlink(full) {
			continue
		}
		raw, err := os.ReadFile(full)
		if err != nil {
			continue
		}
		if len(raw) > maxMappedCommandBytes {
			raw = raw[:maxMappedCommandBytes]
		}
		return name, string(raw)
	}
	return "", ""
}

func extractFrontmatterOrSummary(raw string) string {
	norm := strings.ReplaceAll(strings.TrimPrefix(raw, "\uFEFF"), "\r\n", "\n")
	if strings.HasPrefix(strings.TrimSpace(norm), "---") {
		lines := strings.Split(norm, "\n")
		for i := 1; i < len(lines); i++ {
			t := strings.TrimSpace(lines[i])
			if t == "---" || t == "..." {
				for _, fl := range lines[1:i] {
					if idx := strings.IndexByte(fl, ':'); idx > 0 {
						k := strings.ToLower(strings.TrimSpace(fl[:idx]))
						if k == "description" {
							desc := strings.Trim(strings.TrimSpace(fl[idx+1:]), `"'`)
							if desc != "" {
								return truncateRunes(desc, 200)
							}
						}
					}
				}
				break
			}
		}
	}
	return truncateRunes(extractMarkdownSummary(norm), 200)
}

func truncateRunes(s string, maxRunes int) string {
	cleaned := strings.TrimSpace(strings.ReplaceAll(s, "\n", " "))
	runes := []rune(cleaned)
	if len(runes) <= maxRunes {
		return cleaned
	}
	return string(runes[:maxRunes-1]) + "…"
}

func discoverHookNames(rootDir string) []string {
	hooksFile := filepath.Join(rootDir, "hooks", "hooks.json")
	if !isRegularFileNoSymlink(hooksFile) {
		return nil
	}
	raw, err := os.ReadFile(hooksFile)
	if err != nil || len(raw) > maxMappedCommandBytes {
		return nil
	}
	var doc struct {
		Hooks map[string]json.RawMessage `json:"hooks"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil || len(doc.Hooks) == 0 {
		return nil
	}
	names := make([]string, 0, len(doc.Hooks))
	for k := range doc.Hooks {
		if trimmed := strings.TrimSpace(k); trimmed != "" {
			names = append(names, trimmed)
		}
	}
	sort.Strings(names)
	return names
}
