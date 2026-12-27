package importer

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/protobuf/encoding/protojson"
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
	SchemaVersion int                            `json:"schemaVersion"`
	ID            string                         `json:"id"`
	DisplayName   string                         `json:"displayName"`
	Version       string                         `json:"version"`
	Description   string                         `json:"description,omitempty"`
	Icon          string                         `json:"icon,omitempty"`
	Runtime       generatedRuntimeJSON           `json:"runtime"`
	SkillDirs     []string                       `json:"skillDirs,omitempty"`
	McpServers    []generatedMcpServerJSON       `json:"mcpServers,omitempty"`
	Abilities     map[string][]string            `json:"abilities"`
	Permissions   []string                       `json:"permissions,omitempty"`
	Windows       []generatedWindowBlueprintJSON `json:"windows,omitempty"`
}

type generatedWindowPlatformJSON struct {
	Mode            string `json:"mode,omitempty"`
	ViewID          string `json:"viewId,omitempty"`
	StaticViewPath  string `json:"staticViewPath,omitempty"`
	LiveCapsuleSync bool   `json:"liveCapsuleSync,omitempty"`
}

type generatedWindowBlueprintJSON struct {
	WindowKey        string                       `json:"windowKey"`
	Preset           string                       `json:"preset"`
	Title            string                       `json:"title,omitempty"`
	AutoOpenOnEnable bool                         `json:"autoOpenOnEnable"`
	UIMode           string                       `json:"uiMode,omitempty"`
	ViewID           string                       `json:"viewId,omitempty"`
	StaticViewPath   string                       `json:"staticViewPath,omitempty"`
	ChromeMode       string                       `json:"chromeMode,omitempty"`
	DefaultWidth     uint32                       `json:"defaultWidth,omitempty"`
	DefaultHeight    uint32                       `json:"defaultHeight,omitempty"`
	MinWidth         uint32                       `json:"minWidth,omitempty"`
	MinHeight        uint32                       `json:"minHeight,omitempty"`
	MaxWidth         uint32                       `json:"maxWidth,omitempty"`
	MaxHeight        uint32                       `json:"maxHeight,omitempty"`
	Resizable        *bool                        `json:"resizable,omitempty"`
	AlwaysOnTop      *bool                        `json:"alwaysOnTop,omitempty"`
	Transparent      *bool                        `json:"transparent,omitempty"`
	ClickThrough     string                       `json:"clickThrough,omitempty"`
	SnapToEdge       bool                         `json:"snapToEdge,omitempty"`
	Mobile           *generatedWindowPlatformJSON `json:"mobile,omitempty"`
	Web              *generatedWindowPlatformJSON `json:"web,omitempty"`
	Tui              *generatedWindowPlatformJSON `json:"tui,omitempty"`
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

	stagingDir := filepath.Join(pluginsDir, ".staging-"+pluginID+"-"+utility.TempHexSuffixOrTime(6))
	if err := os.MkdirAll(stagingDir, 0o700); err != nil {
		return "", fmt.Errorf("create staging dir: %w", err)
	}
	cleanupStaging := true
	defer func() {
		if cleanupStaging {
			_ = os.RemoveAll(stagingDir)
		}
	}()

	// 1. 整包无损安全拷贝（保留 .claude-plugin/.codex-plugin、skills/、commands/、agents/、hooks/、.mcp.json、scripts/、assets/、README.md 等全部原生结构），
	//    全程拒绝指向包根目录外的符号链接与目录软链，跳过 .git/.in_use/.DS_Store 及宿主托管元文件。
	if cErr := copyWholePackageNoEscape(ins.resolvedDir, stagingDir); cErr != nil {
		return "", fmt.Errorf("copy external plugin package: %w", cErr)
	}

	// 2. 图标资源路径锚定（已随整包拷贝至 stagingDir）。
	iconTargetRel := ""
	if ins.iconRelSrc != "" {
		if _, rErr := resolveSafeSubfile(stagingDir, ins.iconRelSrc); rErr == nil {
			iconTargetRel = ins.iconRelSrc
		}
	}

	// 3. 记录包内真实存在的原生 skills 目录（不再生成降级 mapped-commands 污染技能列表）。
	skillDirs := append([]string(nil), ins.skillRelDirs...)

	// 4. 提取原包归档的 agents 元信息（文件本身已随整包保留于原相对路径）。
	var agentMetas []PreservedAgentMeta
	for _, ag := range ins.agentFiles {
		agentMetas = append(agentMetas, PreservedAgentMeta{
			Name:        ag.Name,
			File:        ag.RelFile,
			Description: ag.Description,
		})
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
			if !slices.Contains(perms, p) {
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

	// 7. 生成 manifest.json、可选标准 ui/ 静态视图产物与 .verdor-import.json。
	abilities := map[string][]string{}
	var windows []generatedWindowBlueprintJSON
	if ins.codexPet != nil {
		uiDir := filepath.Join(stagingDir, "ui")
		if mkErr := os.MkdirAll(uiDir, 0o700); mkErr != nil {
			return "", fmt.Errorf("create ui dir for codex pet: %w", mkErr)
		}
		srcSprite, sErr := resolveSafeSubfile(ins.resolvedDir, ins.codexPet.SpritesheetFile)
		if sErr != nil {
			return "", fmt.Errorf("resolve codex spritesheet: %w", sErr)
		}
		dstSprite := filepath.Join(uiDir, ins.codexPet.SpritesheetFile)
		if cpErr := copySingleFile(srcSprite, dstSprite, 0o600); cpErr != nil {
			return "", fmt.Errorf("copy codex spritesheet into ui/: %w", cpErr)
		}
		viewDoc := SynthesizeCodexPetViewDocument(ins.codexPet)
		viewBytes, mErr := (protojson.MarshalOptions{Indent: "  "}).Marshal(viewDoc)
		if mErr != nil {
			return "", fmt.Errorf("marshal synthesized codex pet view: %w", mErr)
		}
		viewBytes = append(viewBytes, '\n')
		const staticViewFile = "mascot.view.json"
		if wErr := os.WriteFile(filepath.Join(uiDir, staticViewFile), viewBytes, 0o600); wErr != nil {
			return "", fmt.Errorf("write static view json: %w", wErr)
		}

		abilities["provides"] = []string{pluginsdk.AbilityUIWindow, pluginsdk.AbilityUISDUI}
		resizableFalse := false
		alwaysOnTopTrue := true
		transparentTrue := true
		windows = []generatedWindowBlueprintJSON{{
			WindowKey:        "mascot",
			Preset:           pluginsdk.WindowPresetOverlay,
			Title:            utility.FirstNonBlank(ins.DisplayName, pluginID),
			AutoOpenOnEnable: false,
			UIMode:           "declarative",
			ViewID:           "mascot",
			StaticViewPath:   staticViewFile,
			ChromeMode:       pluginsdk.WindowChromeFrameless,
			DefaultWidth:     112,
			DefaultHeight:    121,
			MinWidth:         48,
			MinHeight:        48,
			MaxWidth:         420,
			MaxHeight:        420,
			Resizable:        &resizableFalse,
			AlwaysOnTop:      &alwaysOnTopTrue,
			Transparent:      &transparentTrue,
			ClickThrough:     pluginsdk.WindowClickThroughDynamic,
			SnapToEdge:       true,
			Mobile:           &generatedWindowPlatformJSON{Mode: "declarative", ViewID: "mascot", StaticViewPath: staticViewFile, LiveCapsuleSync: true},
			Web:              &generatedWindowPlatformJSON{Mode: "declarative", ViewID: "mascot", StaticViewPath: staticViewFile},
			Tui:              &generatedWindowPlatformJSON{Mode: "declarative", ViewID: "mascot", StaticViewPath: staticViewFile},
		}}
	}

	manifestObj := generatedManifestJSON{
		SchemaVersion: 1,
		ID:            pluginID,
		DisplayName:   utility.FirstNonBlank(ins.DisplayName, pluginID),
		Version:       utility.FirstNonBlank(ins.Version, "0.1.0"),
		Description:   ins.Description,
		Icon:          iconTargetRel,
		Runtime:       generatedRuntimeJSON{Kind: "assets"},
		SkillDirs:     skillDirs,
		McpServers:    mcpList,
		Abilities:     abilities,
		Permissions:   perms,
		Windows:       windows,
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
		backupDir = filepath.Join(pluginsDir, ".backup-"+pluginID+"-"+utility.TempHexSuffixOrTime(6))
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
		ToolApprovalOverrides: cloneNonEmptyMap(srv.ToolApprovalOverrides),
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
		Components:    append([]BundleComponent(nil), ins.BundleComponents...),
		ReadmeRelPath: ins.ReadmeRelPath,
	}
}

const (
	maxWholePackageBytes int64 = 256 * 1024 * 1024 // 单外部插件整包拷贝体积安全上限（256 MiB）
	maxWholePackageFiles       = 8192              // 单外部插件整包拷贝文件数安全上限
)

// copyWholePackageNoEscape 将外部插件根目录完整安全拷贝至 dstDir，保留原始生态目录与清单，
// 跳过版本控制与宿主托管元文件，并严格拦截包外符号链接与目录软链。
func copyWholePackageNoEscape(pkgRoot, dstDir string) error {
	cleanRoot, err := filepath.Abs(pkgRoot)
	if err != nil {
		return err
	}
	if realRoot, rErr := filepath.EvalSymlinks(cleanRoot); rErr == nil {
		cleanRoot = realRoot
	}

	var totalBytes int64
	var totalFiles int

	return filepath.WalkDir(pkgRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		relFromSrc, err := filepath.Rel(pkgRoot, path)
		if err != nil {
			return err
		}
		if relFromSrc == "." {
			return nil
		}
		if strings.HasPrefix(relFromSrc, "..") {
			return fmt.Errorf("path %q escapes source tree %q", path, pkgRoot)
		}

		base := filepath.Base(relFromSrc)
		slashRel := filepath.ToSlash(relFromSrc)

		// 跳过版本控制缓存、操作系统元数据与 Verdor 宿主独占元文件。
		if base == ".git" || base == ".in_use" || base == ".DS_Store" || strings.HasPrefix(base, ".staging-") || strings.HasPrefix(base, ".backup-") {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if slashRel == "manifest.json" || slashRel == ".verdor-import.json" || slashRel == ".verdor-market.json" {
			return nil
		}

		info, lErr := os.Lstat(path)
		if lErr != nil {
			return lErr
		}
		srcToRead := path
		if info.Mode()&os.ModeSymlink != 0 {
			resolved, rErr := filepath.EvalSymlinks(path)
			if rErr != nil {
				return fmt.Errorf("symlink %q cannot be resolved: %w", path, rErr)
			}
			rel, relErr := filepath.Rel(cleanRoot, resolved)
			if relErr != nil || strings.HasPrefix(rel, "..") {
				return fmt.Errorf("symlink %q escapes plugin package root %q", path, cleanRoot)
			}
			if st, sErr := os.Stat(resolved); sErr == nil && st.IsDir() {
				return fmt.Errorf("directory symlink %q is forbidden", path)
			}
			srcToRead = resolved
			info, lErr = os.Stat(resolved)
			if lErr != nil {
				return lErr
			}
		}

		dstPath := filepath.Join(dstDir, relFromSrc)
		if info.IsDir() {
			return os.MkdirAll(dstPath, 0o700)
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		totalFiles++
		if totalFiles > maxWholePackageFiles {
			return fmt.Errorf("plugin package exceeds %d files safety limit", maxWholePackageFiles)
		}
		totalBytes += info.Size()
		if totalBytes > maxWholePackageBytes {
			return fmt.Errorf("plugin package exceeds %d bytes safety limit", maxWholePackageBytes)
		}
		perm := os.FileMode(0o600)
		if info.Mode().Perm()&0o100 != 0 {
			perm = 0o700
		}
		return copySingleFile(srcToRead, dstPath, perm)
	})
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
	copyErr, closeErr := utility.CopyAndClose(out, in)
	if copyErr != nil {
		return copyErr
	}
	return closeErr
}
