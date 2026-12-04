package importer

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 外部资产探测、兼容矩阵构建与环境变量提取
// ==============================

const maxMappedCommandBytes = 256 * 1024

var (
	envExprRegex     = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}`)
	reservedPrefixes = []string{"verdor-", "core-", "builtin-", "system-"}
)

// InspectResolvedSource 将已解析的插件源（或市场目录）转换为只读 [Inspection] 报告。
func InspectResolvedSource(
	res *ResolvedSource,
	existingPluginsDir string,
	loadSecretsFn func(pluginID string) (map[string]string, error),
) (*Inspection, error) {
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
				DisplayName:       firstNonEmptyStr(e.DisplayName, e.Name),
				Version:           firstNonEmptyStr(e.Version, "0.1.0"),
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
			DisplayName:        firstNonEmptyStr(res.Catalog.Name, "Plugin Marketplace"),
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

	// 1. 图标资源（可选）
	if pkg.IconRelPath != "" {
		if absIcon, rErr := resolveSafeSubfile(pkg.RootDir, pkg.IconRelPath); rErr == nil {
			_ = absIcon
			ins.iconRelSrc = filepath.ToSlash(filepath.Clean(pkg.IconRelPath))
		}
	}

	// 2. Skills 扫描
	seenSkills := make(map[string]struct{})
	for _, rel := range pkg.SkillRelPaths {
		dir, rErr := resolveSafeSubdir(pkg.RootDir, rel)
		if rErr != nil {
			continue
		}
		entries, dErr := os.ReadDir(dir)
		if dErr != nil {
			continue
		}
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
			ins.skillSources = append(ins.skillSources, skillDirSource{
				SkillName: ent.Name(),
				SrcDir:    skillDir,
			})
			ins.Compatibility = append(ins.Compatibility, CompatEntryWithStatus{
				AssetKind: "skill",
				Name:      ent.Name(),
				Target:    "skills/" + ent.Name(),
				Status:    corev1.ImportCompatibilityStatus_IMPORT_COMPATIBILITY_STATUS_SUPPORTED,
				Note:      "原生接入 SkillRegistry",
			})
		}
	}

	// 3. Commands 降级映射为只读 Skill
	for _, rel := range pkg.CommandRelPaths {
		dir, rErr := resolveSafeSubdir(pkg.RootDir, rel)
		if rErr != nil {
			continue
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
			skillSlug := sanitizeSlug(suggestedID + "-cmd-" + cmdBase)
			desc, rendered := convertCommandToSkillMarkdown(pkg.Name, cmdBase, skillSlug, string(raw))
			ins.commandMappings = append(ins.commandMappings, commandSkillMapping{
				CommandName: cmdBase,
				SkillName:   skillSlug,
				Description: desc,
				Content:     rendered,
			})
			ins.Compatibility = append(ins.Compatibility, CompatEntryWithStatus{
				AssetKind: "command",
				Name:      cmdBase,
				Target:    "mapped-commands/" + skillSlug,
				Status:    corev1.ImportCompatibilityStatus_IMPORT_COMPATIBILITY_STATUS_DEGRADED,
				Note:      "Slash 命令已降级映射为只读 Skill",
			})
		}
	}

	// 4. Agents 元信息保留
	for _, rel := range pkg.AgentRelPaths {
		dir, rErr := resolveSafeSubdir(pkg.RootDir, rel)
		if rErr != nil {
			continue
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
			desc := extractMarkdownSummary(string(raw))
			ins.agentFiles = append(ins.agentFiles, preservedAgentFile{
				Name:        agentName,
				RelFile:     "agents/" + name,
				SrcPath:     agentPath,
				Description: desc,
			})
			ins.Compatibility = append(ins.Compatibility, CompatEntryWithStatus{
				AssetKind: "agent",
				Name:      agentName,
				Target:    "agents/" + name,
				Status:    corev1.ImportCompatibilityStatus_IMPORT_COMPATIBILITY_STATUS_PRESERVED,
				Note:      "已归档元信息（暂未绑定 SubSession 预设）",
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
			Note:      "解析失败: " + mcpErr.Error(),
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
				Headers:               cloneStringMap(srv.Headers),
				Env:                   cloneStringMap(srv.Env),
				StartupTimeoutSec:     srv.StartupTimeoutSec,
				ToolTimeoutSec:        srv.ToolTimeoutSec,
				ToolApprovalOverrides: cloneStringMap(srv.ToolApprovalOverrides),
				HasStdioCommand:       srv.Transport == "stdio",
			}
			ins.McpServers = append(ins.McpServers, preview)
			ins.Compatibility = append(ins.Compatibility, CompatEntryWithStatus{
				AssetKind: "mcp",
				Name:      srv.OrigName,
				Target:    "mcpServers." + srvID,
				Status:    corev1.ImportCompatibilityStatus_IMPORT_COMPATIBILITY_STATUS_SUPPORTED,
				Note:      "接入宿主 ExternalMCPPool（" + srv.Transport + "）",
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

	// 6. 明确跳过的不兼容资产
	if pkg.HasInlineHooks || isRegularFileNoSymlink(filepath.Join(pkg.RootDir, "hooks", "hooks.json")) || isDirExists(filepath.Join(pkg.RootDir, "hooks")) {
		ins.Compatibility = append(ins.Compatibility, CompatEntryWithStatus{
			AssetKind: "hooks",
			Name:      "hooks",
			Status:    corev1.ImportCompatibilityStatus_IMPORT_COMPATIBILITY_STATUS_SKIPPED,
			Note:      "Verdor 暂不支持外部生命周期 Hook 脚本",
		})
	}
	if pkg.HasLspInline || isRegularFileNoSymlink(filepath.Join(pkg.RootDir, ".lsp.json")) {
		ins.Compatibility = append(ins.Compatibility, CompatEntryWithStatus{
			AssetKind: "lsp",
			Name:      "lspServers",
			Status:    corev1.ImportCompatibilityStatus_IMPORT_COMPATIBILITY_STATUS_SKIPPED,
			Note:      "Verdor 暂不支持插件级 LSP 服务托管",
		})
	}
	if pkg.HasAppsField || isRegularFileNoSymlink(filepath.Join(pkg.RootDir, ".app.json")) {
		ins.Compatibility = append(ins.Compatibility, CompatEntryWithStatus{
			AssetKind: "apps",
			Name:      ".app.json",
			Status:    corev1.ImportCompatibilityStatus_IMPORT_COMPATIBILITY_STATUS_SKIPPED,
			Note:      "OpenAI 云端连接器协议强绑定 ChatGPT 服务端，暂不可跨宿主运行",
		})
	}
	if pkg.HasUserConfig {
		ins.Compatibility = append(ins.Compatibility, CompatEntryWithStatus{
			AssetKind: "user_config",
			Name:      "userConfig",
			Status:    corev1.ImportCompatibilityStatus_IMPORT_COMPATIBILITY_STATUS_SKIPPED,
			Note:      "Verdor 暂不支持 Claude userConfig 交互配置表单",
		})
	}
	if pkg.HasWorkflows || isDirExists(filepath.Join(pkg.RootDir, "workflows")) {
		ins.Compatibility = append(ins.Compatibility, CompatEntryWithStatus{
			AssetKind: "workflows",
			Name:      "workflows",
			Status:    corev1.ImportCompatibilityStatus_IMPORT_COMPATIBILITY_STATUS_SKIPPED,
			Note:      "Verdor 暂不支持外部 JS 工作流脚本运行时",
		})
	}

	// 7. 计算是否需要用户执行确认
	var reasons []string
	for _, m := range ins.McpServers {
		if m.HasStdioCommand {
			reasons = append(reasons, fmt.Sprintf("包含本地 stdio MCP 命令（%s: %s）", m.Name, m.Command))
		}
	}
	if isDirExists(filepath.Join(pkg.RootDir, "scripts")) {
		reasons = append(reasons, "插件目录内包含 scripts/ 可执行辅助脚本")
	}
	if len(ins.EnvRequirements) > 0 {
		reasons = append(reasons, fmt.Sprintf("引用 %d 项外部环境变量", len(ins.EnvRequirements)))
	}
	if len(reasons) > 0 {
		ins.RequiresExecutionApproval = true
		ins.ApprovalSummary = strings.Join(reasons, "；")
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

	trimmed := bytesTrimSpace(pkg.McpConfigValue)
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
		if !containsStr(req.ReferencedBy, srv.OrigName) {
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

func resolveSafeSubdir(rootDir, rel string) (string, error) {
	cleaned := filepath.Clean(strings.TrimSpace(rel))
	if cleaned == "" || filepath.IsAbs(cleaned) || strings.HasPrefix(cleaned, "..") {
		return "", fmt.Errorf("relative path %q escapes root", rel)
	}
	abs := filepath.Join(rootDir, cleaned)
	relCheck, err := filepath.Rel(rootDir, abs)
	if err != nil || strings.HasPrefix(relCheck, "..") {
		return "", fmt.Errorf("relative path %q escapes root", rel)
	}
	st, err := os.Lstat(abs)
	if err != nil || st.Mode()&os.ModeSymlink != 0 || !st.IsDir() {
		return "", fmt.Errorf("directory %q unavailable or symlink", rel)
	}
	return abs, nil
}

func resolveSafeSubfile(rootDir, rel string) (string, error) {
	cleaned := filepath.Clean(strings.TrimSpace(rel))
	if cleaned == "" || filepath.IsAbs(cleaned) || strings.HasPrefix(cleaned, "..") {
		return "", fmt.Errorf("relative file %q escapes root", rel)
	}
	abs := filepath.Join(rootDir, cleaned)
	relCheck, err := filepath.Rel(rootDir, abs)
	if err != nil || strings.HasPrefix(relCheck, "..") {
		return "", fmt.Errorf("relative file %q escapes root", rel)
	}
	if !isRegularFileNoSymlink(abs) {
		return "", fmt.Errorf("file %q unavailable or symlink", rel)
	}
	return abs, nil
}

func cloneStringMap(src map[string]string) map[string]string {
	if len(src) == 0 {
		return nil
	}
	out := make(map[string]string, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

func containsStr(slice []string, item string) bool {
	for _, s := range slice {
		if s == item {
			return true
		}
	}
	return false
}
