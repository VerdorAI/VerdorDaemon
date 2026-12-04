package importer

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// ==============================
// 外部插件原子物化安装与卸载
// ==============================

// InstallOptions 描述将 [Inspection] 原子物化落盘至 `~/.verdor/daemon/plugins/<id>/` 的全部参数。
type InstallOptions struct {
	Inspection        *Inspection
	PluginID          string
	PluginsDir        string
	PluginDataDir     string
	EnvValues         map[string]string
	OverwriteExisting bool
	SaveSecrets       func(pluginDataDir string, values map[string]string) error
	ValidateStaged    func(stagedDir string) error
}

type generatedManifestJSON struct {
	SchemaVersion int                       `json:"schemaVersion"`
	ID            string                    `json:"id"`
	DisplayName   string                    `json:"displayName"`
	Version       string                    `json:"version"`
	Description   string                    `json:"description,omitempty"`
	Icon          string                    `json:"icon,omitempty"`
	Runtime       generatedRuntimeJSON      `json:"runtime"`
	SkillDirs     []string                  `json:"skillDirs,omitempty"`
	McpServers    []generatedMcpServerJSON  `json:"mcpServers,omitempty"`
	Abilities     map[string][]string       `json:"abilities"`
	Permissions   []string                  `json:"permissions,omitempty"`
}

type generatedRuntimeJSON struct {
	Kind string `json:"kind"`
}

type generatedMcpServerJSON struct {
	ID                    string            `json:"id"`
	Name                  string            `json:"name"`
	Transport             string            `json:"transport"`
	Command               string            `json:"command,omitempty"`
	Args                  []string          `json:"args,omitempty"`
	Cwd                   string            `json:"cwd,omitempty"`
	URL                   string            `json:"url,omitempty"`
	Headers               map[string]string `json:"headers,omitempty"`
	Env                   map[string]string `json:"env,omitempty"`
	StartupTimeoutSec     int               `json:"startupTimeoutSec,omitempty"`
	ToolTimeoutSec        int               `json:"toolTimeoutSec,omitempty"`
	ToolApprovalOverrides map[string]string `json:"toolApprovalOverrides,omitempty"`
}

// MaterializeAndInstall 将已预审的外部插件安全拷贝并转换到目标目录。
//
// 整个过程先写入 `<pluginsDir>/.staging-<pluginID>-<rand>`，校验通过后再原子重命名；
// 源包内若出现任何指向包根目录之外的符号链接，立刻拒绝安装并清理临时目录。
func MaterializeAndInstall(opts InstallOptions) (finalDir string, err error) {
	ins := opts.Inspection
	if ins == nil || strings.TrimSpace(ins.resolvedDir) == "" {
		return "", errors.New("inspection has no resolved plugin directory")
	}
	pluginID := strings.TrimSpace(opts.PluginID)
	if pluginID == "" {
		pluginID = ins.SuggestedPluginID
	}
	if pluginID == "" || strings.ContainsAny(pluginID, `/\`) || strings.HasPrefix(pluginID, ".") || strings.Contains(pluginID, "..") {
		return "", fmt.Errorf("invalid plugin_id %q", pluginID)
	}
	pluginsDir := strings.TrimSpace(opts.PluginsDir)
	if pluginsDir == "" {
		return "", errors.New("plugins directory is required")
	}
	if err := os.MkdirAll(pluginsDir, 0o700); err != nil {
		return "", fmt.Errorf("create plugins dir: %w", err)
	}

	targetDir := filepath.Join(pluginsDir, pluginID)
	if _, statErr := os.Lstat(targetDir); statErr == nil && !opts.OverwriteExisting {
		return "", fmt.Errorf("plugin %q already exists (set overwrite_existing=true to replace)", pluginID)
	}

	stagingDir := filepath.Join(pluginsDir, ".staging-"+pluginID+"-"+randomHex(6))
	if err := os.MkdirAll(stagingDir, 0o700); err != nil {
		return "", fmt.Errorf("create staging dir: %w", err)
	}
	cleanupStaging := true
	defer func() {
		if cleanupStaging {
			_ = os.RemoveAll(stagingDir)
		}
	}()

	// 1. 拷贝可选 scripts/ 目录（若存在）供 Skill 或本地 stdio 命令引用。
	if scriptsSrc := filepath.Join(ins.resolvedDir, "scripts"); isDirExists(scriptsSrc) {
		if cErr := copyTreeNoEscape(ins.resolvedDir, scriptsSrc, filepath.Join(stagingDir, "scripts")); cErr != nil {
			return "", fmt.Errorf("copy scripts: %w", cErr)
		}
	}

	// 2. 拷贝可选图标文件。
	iconTargetRel := ""
	if ins.iconRelSrc != "" {
		srcIcon, rErr := resolveSafeSubfile(ins.resolvedDir, ins.iconRelSrc)
		if rErr == nil {
			ext := filepath.Ext(srcIcon)
			iconTargetRel = "assets/icon" + ext
			if cErr := copySingleFile(srcIcon, filepath.Join(stagingDir, iconTargetRel), 0o600); cErr != nil {
				iconTargetRel = ""
			}
		}
	}

	// 3. 拷贝原生 skills/ 实体目录（拒绝越界软链）。
	var skillDirs []string
	if len(ins.skillSources) > 0 {
		skillsRoot := filepath.Join(stagingDir, "skills")
		for _, sk := range ins.skillSources {
			if cErr := copyTreeNoEscape(ins.resolvedDir, sk.SrcDir, filepath.Join(skillsRoot, sk.SkillName)); cErr != nil {
				return "", fmt.Errorf("copy skill %q: %w", sk.SkillName, cErr)
			}
		}
		skillDirs = append(skillDirs, "skills")
	}

	// 4. 写入降级映射的 mapped-commands/*/SKILL.md 与只读 commands/ 归档。
	if len(ins.commandMappings) > 0 {
		for _, cm := range ins.commandMappings {
			cmdSkillDir := filepath.Join(stagingDir, "mapped-commands", cm.SkillName)
			if mErr := os.MkdirAll(cmdSkillDir, 0o700); mErr != nil {
				return "", fmt.Errorf("create mapped command dir: %w", mErr)
			}
			if wErr := os.WriteFile(filepath.Join(cmdSkillDir, "SKILL.md"), []byte(cm.Content), 0o600); wErr != nil {
				return "", fmt.Errorf("write mapped command skill: %w", wErr)
			}
		}
		skillDirs = append(skillDirs, "mapped-commands")
	}

	// 5. 归档 agents/*.md 只读元信息。
	var agentMetas []PreservedAgentMeta
	if len(ins.agentFiles) > 0 {
		agentsDst := filepath.Join(stagingDir, "agents")
		if mErr := os.MkdirAll(agentsDst, 0o700); mErr != nil {
			return "", fmt.Errorf("create agents dir: %w", mErr)
		}
		for _, ag := range ins.agentFiles {
			dstPath := filepath.Join(stagingDir, ag.RelFile)
			if cErr := copySingleFile(ag.SrcPath, dstPath, 0o600); cErr != nil {
				return "", fmt.Errorf("archive agent %q: %w", ag.Name, cErr)
			}
			agentMetas = append(agentMetas, PreservedAgentMeta{
				Name:        ag.Name,
				File:        ag.RelFile,
				Description: ag.Description,
			})
		}
	}

	// 6. 隔离敏感环境变量并转换 MCP 服务器配置。
	secretsToSave := make(map[string]string)
	for k, v := range opts.EnvValues {
		key := strings.TrimSpace(k)
		if key != "" && strings.TrimSpace(v) != "" {
			secretsToSave[key] = v
		}
	}

	var mcpList []generatedMcpServerJSON
	var perms []string
	for _, srv := range ins.rawMcpServers {
		srvID := buildNamespacedMcpServerID(pluginID, srv.OrigName)
		converted, srvPerms := convertMcpServerForManifest(srv, srvID, targetDir, secretsToSave)
		mcpList = append(mcpList, converted)
		for _, p := range srvPerms {
			if !containsStr(perms, p) {
				perms = append(perms, p)
			}
		}
	}
	if len(secretsToSave) > 0 && opts.SaveSecrets != nil && strings.TrimSpace(opts.PluginDataDir) != "" {
		dataDir := filepath.Join(opts.PluginDataDir, pluginID)
		if sErr := opts.SaveSecrets(dataDir, secretsToSave); sErr != nil {
			return "", fmt.Errorf("save plugin secrets: %w", sErr)
		}
	}

	// 7. 生成 manifest.json 与 .verdor-import.json。
	manifestObj := generatedManifestJSON{
		SchemaVersion: 1,
		ID:            pluginID,
		DisplayName:   firstNonEmptyStr(ins.DisplayName, pluginID),
		Version:       firstNonEmptyStr(ins.Version, "0.1.0"),
		Description:   ins.Description,
		Icon:          iconTargetRel,
		Runtime:       generatedRuntimeJSON{Kind: "assets"},
		SkillDirs:     skillDirs,
		McpServers:    mcpList,
		Abilities:     map[string][]string{},
		Permissions:   perms,
	}
	mBytes, err := json.MarshalIndent(manifestObj, "", "  ")
	if err != nil {
		return "", fmt.Errorf("marshal manifest.json: %w", err)
	}
	mBytes = append(mBytes, '\n')
	if err := os.WriteFile(filepath.Join(stagingDir, "manifest.json"), mBytes, 0o600); err != nil {
		return "", fmt.Errorf("write manifest.json: %w", err)
	}

	originObj := buildOriginFile(ins, agentMetas)
	oBytes, err := json.MarshalIndent(originObj, "", "  ")
	if err != nil {
		return "", fmt.Errorf("marshal .verdor-import.json: %w", err)
	}
	oBytes = append(oBytes, '\n')
	if err := os.WriteFile(filepath.Join(stagingDir, ".verdor-import.json"), oBytes, 0o600); err != nil {
		return "", fmt.Errorf("write .verdor-import.json: %w", err)
	}

	// 8. 切换前通过宿主校验门禁（LoadManifest）。
	if opts.ValidateStaged != nil {
		if vErr := opts.ValidateStaged(stagingDir); vErr != nil {
			return "", fmt.Errorf("staged plugin failed manifest validation: %w", vErr)
		}
	}

	// 9. 同文件系统原子切入（覆写时先备份旧目录，失败回滚）。
	var backupDir string
	if _, statErr := os.Lstat(targetDir); statErr == nil {
		backupDir = filepath.Join(pluginsDir, ".backup-"+pluginID+"-"+randomHex(6))
		if rErr := os.Rename(targetDir, backupDir); rErr != nil {
			return "", fmt.Errorf("backup existing plugin dir: %w", rErr)
		}
	}
	if rErr := os.Rename(stagingDir, targetDir); rErr != nil {
		if backupDir != "" {
			_ = os.Rename(backupDir, targetDir)
		}
		return "", fmt.Errorf("activate installed plugin dir: %w", rErr)
	}
	cleanupStaging = false
	if backupDir != "" {
		_ = os.RemoveAll(backupDir)
	}
	return targetDir, nil
}

// ==============================
// 私有资产转换、安全树拷贝与路径锚定辅助
// ==============================

func convertMcpServerForManifest(
	srv parsedMcpServer,
	srvID string,
	finalPluginDir string,
	secretsToSave map[string]string,
) (generatedMcpServerJSON, []string) {
	var perms []string
	replaceVars := func(val string, allowSecretPlaceholder bool) string {
		s := strings.ReplaceAll(val, "${CLAUDE_PLUGIN_ROOT}", finalPluginDir)
		s = strings.ReplaceAll(s, "${CODEX_PLUGIN_ROOT}", finalPluginDir)
		if !allowSecretPlaceholder {
			return s
		}
		return envExprRegex.ReplaceAllStringFunc(s, func(match string) string {
			sub := envExprRegex.FindStringSubmatch(match)
			if len(sub) < 2 {
				return match
			}
			varName := sub[1]
			if varName == "CLAUDE_PLUGIN_ROOT" || varName == "CODEX_PLUGIN_ROOT" || strings.HasPrefix(varName, "SECRET:") {
				return match
			}
			hasDef := strings.Contains(match, ":-")
			defVal := ""
			if len(sub) >= 3 {
				defVal = sub[2]
			}
			if _, provided := secretsToSave[varName]; provided || !hasDef {
				return "${SECRET:" + varName + "}"
			}
			return defVal
		})
	}

	out := generatedMcpServerJSON{
		ID:                    srvID,
		Name:                  srv.OrigName,
		Transport:             srv.Transport,
		Command:               replaceVars(srv.Command, false),
		URL:                   replaceVars(srv.URL, true),
		StartupTimeoutSec:     srv.StartupTimeoutSec,
		ToolTimeoutSec:        srv.ToolTimeoutSec,
		ToolApprovalOverrides: cloneStringMap(srv.ToolApprovalOverrides),
	}
	for _, a := range srv.Args {
		out.Args = append(out.Args, replaceVars(a, true))
	}
	if srv.Cwd != "" {
		c := replaceVars(srv.Cwd, false)
		if !filepath.IsAbs(c) {
			joined := filepath.Clean(filepath.Join(finalPluginDir, c))
			rel, relErr := filepath.Rel(finalPluginDir, joined)
			if relErr != nil || strings.HasPrefix(rel, "..") {
				joined = finalPluginDir
			}
			c = joined
		}
		out.Cwd = c
	}
	if len(srv.Headers) > 0 {
		out.Headers = make(map[string]string, len(srv.Headers))
		for k, v := range srv.Headers {
			out.Headers[k] = replaceVars(v, true)
		}
	}
	if len(srv.Env) > 0 || len(srv.EnvVars) > 0 {
		out.Env = make(map[string]string)
		for k, v := range srv.Env {
			out.Env[k] = replaceVars(v, true)
		}
		for _, ev := range srv.EnvVars {
			name := strings.TrimSpace(ev)
			if name == "" || name == "PATH" || name == "HOME" || name == "USERPROFILE" || name == "XDG_CACHE_HOME" || name == "LOCALAPPDATA" {
				continue
			}
			if _, exists := out.Env[name]; !exists {
				if _, provided := secretsToSave[name]; provided {
					out.Env[name] = "${SECRET:" + name + "}"
				}
			}
		}
	}
	if srv.Transport == "stdio" {
		perms = append(perms, "mcp:stdio:"+srvID)
	} else if out.URL != "" {
		perms = append(perms, "mcp:remote:"+srvID)
	}
	return out, perms
}

func buildOriginFile(ins *Inspection, agents []PreservedAgentMeta) ImportOriginFile {
	var compat ImportOriginCompat
	for _, item := range ins.Compatibility {
		entry := CompatEntry{
			AssetKind: item.AssetKind,
			Name:      item.Name,
			Target:    item.Target,
			Note:      item.Note,
		}
		switch item.Status {
		case 1:
			compat.Supported = append(compat.Supported, entry)
		case 2:
			compat.Degraded = append(compat.Degraded, entry)
		case 3:
			compat.Preserved = append(compat.Preserved, entry)
		case 4:
			compat.Skipped = append(compat.Skipped, entry)
		}
	}
	return ImportOriginFile{
		SchemaVersion: 1,
		Ecosystem:     EcosystemString(ins.Ecosystem),
		ExternalKey:   ins.ExternalKey,
		Source: ImportOriginSource{
			Kind:            SourceKindString(ins.SourceKind),
			MarketplaceName: ins.MarketplaceName,
			Location:        ins.SourceLocation,
			PluginSelector:  ins.ExternalKey,
			Version:         ins.Version,
			Revision:        ins.SourceRevision,
		},
		ImportedMs:    time.Now().UnixMilli(),
		Compatibility: compat,
		Agents:        agents,
	}
}

// copyTreeNoEscape 递归拷贝 srcDir 到 dstDir，发现任何符号链接立即检查或拒绝包外逃逸。
func copyTreeNoEscape(pkgRoot, srcDir, dstDir string) error {
	cleanRoot, err := filepath.Abs(pkgRoot)
	if err != nil {
		return err
	}
	if realRoot, rErr := filepath.EvalSymlinks(cleanRoot); rErr == nil {
		cleanRoot = realRoot
	}
	return filepath.WalkDir(srcDir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		origPath := path
		info, lErr := os.Lstat(origPath)
		if lErr != nil {
			return lErr
		}
		srcToRead := origPath
		if info.Mode()&os.ModeSymlink != 0 {
			resolved, rErr := filepath.EvalSymlinks(origPath)
			if rErr != nil {
				return fmt.Errorf("symlink %q cannot be resolved: %w", origPath, rErr)
			}
			rel, relErr := filepath.Rel(cleanRoot, resolved)
			if relErr != nil || strings.HasPrefix(rel, "..") {
				return fmt.Errorf("symlink %q escapes plugin package root %q", origPath, cleanRoot)
			}
			// 拒绝目录符号链接防止递归环路。
			if st, sErr := os.Stat(resolved); sErr == nil && st.IsDir() {
				return fmt.Errorf("directory symlink %q is forbidden", origPath)
			}
			srcToRead = resolved
			info, lErr = os.Stat(resolved)
			if lErr != nil {
				return lErr
			}
		}

		relFromSrc, err := filepath.Rel(srcDir, origPath)
		if err != nil {
			return err
		}
		if strings.HasPrefix(relFromSrc, "..") {
			return fmt.Errorf("path %q escapes source tree %q", origPath, srcDir)
		}
		dstPath := filepath.Join(dstDir, relFromSrc)
		if info.IsDir() {
			return os.MkdirAll(dstPath, 0o700)
		}
		perm := os.FileMode(0o600)
		if info.Mode().Perm()&0o100 != 0 {
			perm = 0o700
		}
		return copySingleFile(srcToRead, dstPath, perm)
	})
}

func copySingleFile(src, dst string, perm os.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		return err
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()

	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, perm)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}

func randomHex(nBytes int) string {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}
