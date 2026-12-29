package daemon

import (
	"context"
	"encoding/json"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
)

// ==============================
// 导出六引擎写工具路径提取与物理目标解析（design/0098 §5.1）
// ==============================

// ResolvedEditTarget 表示经虚拟路径还原与工作树归属归一化后的单个 Git 物理文件目标。
type ResolvedEditTarget struct {
	RepoRoot string // 规范化物理 Git 工作树顶层目录（经 EvalSymlinks 归一化）
	MountKey string // 关联挂载键（单仓为 "primary"，虚拟项目为 mount_id）
	RelPath  string // 相对 RepoRoot 的 POSIX 斜杠路径（拒绝 .. / 绝对路径 / .git/）
}

// Key 返回可用于去重与跨阶段匹配的稳定复合键（repoRoot + "\x00" + relPath）。
func (t ResolvedEditTarget) Key() string {
	return t.RepoRoot + "\x00" + t.RelPath
}

// IsWriteFileToolName 判断规范化工具名或原始工具名是否属于六大执行引擎的写文件类工具白名单。
// 覆盖 Claude Code、Codex（含 file_change / apply_patch）、Pi、Bamboo、Antigravity 与 ACP（含 edit/delete/move）。
func IsWriteFileToolName(canonicalToolName, rawToolName string) bool {
	if isCanonicalWriteTool(normalizeWriteToolToken(canonicalToolName)) {
		return true
	}
	if isCanonicalWriteTool(normalizeWriteToolToken(rawToolName)) {
		return true
	}
	return false
}

// ExtractWriteToolTargetPaths 从写文件工具的原始入参 JSON（与可选输出文本）中提取全部目标文件路径。
//
// 完整覆盖六大引擎格式（design/0098 §5.1）：
//   - Claude Code：write / edit / multiedit / notebookedit（含 notebook_path）；
//   - Codex：file_change（解析顶层 changes[].path 及输出兜底）与 apply_patch（全文扫描全部 Update/Add/Delete/Move to 多文件头）；
//   - Pi / Bamboo / Antigravity：write / edit / write_file / edit_file / write_to_file / replace_file_content / multi_replace_file_content / create_file 等；
//   - ACP（25 款驱动）：具名写工具与 edit/delete/move Kind 回退，解析顶层路径键、locations[].path 与 files[]。
func ExtractWriteToolTargetPaths(canonicalToolName, rawToolName, rawArgsJSON, rawOutput string) []string {
	canon := normalizeWriteToolToken(canonicalToolName)
	rawTok := normalizeWriteToolToken(rawToolName)
	if !isCanonicalWriteTool(canon) && !isCanonicalWriteTool(rawTok) {
		return nil
	}

	var out []string
	seen := make(map[string]struct{}, 4)
	addPath := func(raw string) {
		cleaned := cleanExtractedToolPath(raw)
		if cleaned == "" {
			return
		}
		if _, dup := seen[cleaned]; dup {
			return
		}
		seen[cleaned] = struct{}{}
		out = append(out, cleaned)
	}

	isApplyPatch := canon == "apply_patch" || rawTok == "apply_patch"
	isFileChange := canon == "file_change" || rawTok == "file_change"

	if isApplyPatch {
		for _, p := range extractApplyPatchPaths(rawArgsJSON) {
			addPath(p)
		}
	}

	extractJSONWritePaths(rawArgsJSON, addPath)

	if isFileChange && strings.TrimSpace(rawOutput) != "" {
		extractJSONWritePaths(rawOutput, addPath)
	}

	return out
}

// ResolveSessionPhysicalEditTarget 将写工具入参路径还原为会话归属的物理 Git 仓库与相对路径（design/0098 §5.1）。
//
// 解析策略：
//   - 虚拟项目会话：组合 pm.NewVirtualPathResolver(ctx, projectID)（atUnixMs=0 仅解析当前活跃挂载）
//   - pm.TranslateRealToVirtual（反查引擎已 realpath 展开的真实绝对路径）+ 单活跃挂载相对路径兜底；
//   - 单仓 / Worktree 会话：按 WorktreePath -> EffectiveCWD -> WorkspaceRoot 优先级为基准规范化；
//   - 严禁 .. 越界、跨出授权目录或落入 .git/ 元数据目录；非 Git 仓库直接返回 ok=false 静默跳过。
func ResolveSessionPhysicalEditTarget(
	ctx context.Context,
	pm contracts.ProjectManager,
	sess contracts.SessionRecord,
	projectionDir string,
	rawPath string,
) (ResolvedEditTarget, bool) {
	cleaned := cleanExtractedToolPath(rawPath)
	if cleaned == "" || strings.ContainsAny(cleaned, "\x00\r\n") {
		return ResolvedEditTarget{}, false
	}

	// 1. 虚拟项目会话解析链路。
	if pm != nil && strings.TrimSpace(sess.ProjectID) != "" {
		return resolveVirtualProjectEditTarget(ctx, pm, sess.ProjectID, projectionDir, cleaned)
	}

	// 2. 单仓 / Worktree 会话解析链路：WorktreePath -> EffectiveCWD -> WorkspaceRoot。
	baseDir := firstNonBlankPath(sess.WorktreePath, sess.EffectiveCWD, sess.WorkspaceRoot)
	if baseDir == "" {
		return ResolvedEditTarget{}, false
	}
	return resolveSingleRepoEditTarget(ctx, baseDir, "primary", cleaned)
}

// ResolveSessionPhysicalRepoRoots 解析当前会话关联的全部规范化物理 Git 仓库顶层根目录列表，
// 供回合重叠时间窗登记与拓扑变更收口使用。
func ResolveSessionPhysicalRepoRoots(
	ctx context.Context,
	pm contracts.ProjectManager,
	sess contracts.SessionRecord,
) []string {
	var candidates []string
	if pm != nil && strings.TrimSpace(sess.ProjectID) != "" {
		if details, err := pm.GetProject(ctx, sess.ProjectID); err == nil && details != nil {
			for _, m := range details.Mounts {
				if m == nil || m.Status == contracts.MountStatusDetached {
					continue
				}
				if p := strings.TrimSpace(m.ActiveTargetPath); p != "" {
					candidates = append(candidates, p)
				}
			}
		}
	} else {
		if base := firstNonBlankPath(sess.WorktreePath, sess.EffectiveCWD, sess.WorkspaceRoot); base != "" {
			candidates = append(candidates, base)
		}
	}

	seen := make(map[string]struct{}, len(candidates))
	out := make([]string, 0, len(candidates))
	for _, dir := range candidates {
		isGit, topLevel, _, _, err := workspace.ResolveGitRepoDirs(ctx, dir)
		if err != nil || !isGit || topLevel == "" {
			continue
		}
		if _, dup := seen[topLevel]; dup {
			continue
		}
		seen[topLevel] = struct{}{}
		out = append(out, topLevel)
	}
	return out
}

// ==============================
// 私有写工具匹配、路径解析与边界守卫辅助
// ==============================

func normalizeWriteToolToken(name string) string {
	s := strings.ToLower(strings.TrimSpace(name))
	if s == "" {
		return ""
	}
	// 剥离常见轻量命名空间前缀（如 fs/write_file、tools:edit）。
	if idx := strings.LastIndexAny(s, "/:."); idx >= 0 && idx+1 < len(s) {
		tail := strings.TrimSpace(s[idx+1:])
		if tail != "" {
			s = tail
		}
	}
	return s
}

func isCanonicalWriteTool(tok string) bool {
	switch tok {
	case "write", "edit", "delete", "move",
		"multiedit", "multi_edit",
		"notebookedit", "notebook_edit",
		"file_change", "apply_patch",
		"write_file", "edit_file", "write_to_file",
		"replace_file_content", "multi_replace_file_content",
		"create_file", "delete_file", "remove_file",
		"rename_file", "move_file", "patch_file",
		"insert_edit_into_file":
		return true
	default:
		return false
	}
}

func extractApplyPatchPaths(rawArgsJSON string) []string {
	trimmed := strings.TrimSpace(rawArgsJSON)
	if trimmed == "" {
		return nil
	}
	var patchTexts []string
	var obj map[string]json.RawMessage
	if json.Unmarshal([]byte(trimmed), &obj) == nil && obj != nil {
		for _, k := range []string{"patch", "input", "content", "diff", "raw_input", "text"} {
			if raw, ok := obj[k]; ok {
				var s string
				if json.Unmarshal(raw, &s) == nil && strings.TrimSpace(s) != "" {
					patchTexts = append(patchTexts, s)
				}
			}
		}
	} else {
		var plain string
		if json.Unmarshal([]byte(trimmed), &plain) == nil && strings.TrimSpace(plain) != "" {
			patchTexts = append(patchTexts, plain)
		} else {
			patchTexts = append(patchTexts, trimmed)
		}
	}

	prefixes := []string{
		"*** Update File:",
		"*** Add File:",
		"*** Delete File:",
		"*** Move to:",
	}
	var out []string
	for _, text := range patchTexts {
		for _, line := range strings.Split(text, "\n") {
			line = strings.TrimSpace(strings.TrimSuffix(line, "\r"))
			for _, pfx := range prefixes {
				if strings.HasPrefix(line, pfx) {
					if candidate := strings.TrimSpace(strings.TrimPrefix(line, pfx)); candidate != "" {
						out = append(out, candidate)
					}
					break
				}
			}
		}
	}
	return out
}

func extractJSONWritePaths(rawJSON string, add func(string)) {
	trimmed := strings.TrimSpace(rawJSON)
	if trimmed == "" || trimmed == "{}" || trimmed == "null" {
		return
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil || obj == nil {
		return
	}

	// 1. 顶层单路径键（复用 harness.ToolPathKey 并补齐重命名/移动源目键）。
	for k, raw := range obj {
		if isWriteObjectPathKey(k) {
			var s string
			if json.Unmarshal(raw, &s) == nil && strings.TrimSpace(s) != "" {
				add(s)
			}
		}
	}

	// 2. 常见多文件/结构化数组字段：changes[] / files[] / locations[] / edits[] / paths[]。
	for _, listKey := range []string{"changes", "files", "locations", "edits", "paths", "targets"} {
		rawList, ok := obj[listKey]
		if !ok {
			continue
		}
		var elems []json.RawMessage
		if json.Unmarshal(rawList, &elems) != nil {
			continue
		}
		for _, elem := range elems {
			var asStr string
			if json.Unmarshal(elem, &asStr) == nil && strings.TrimSpace(asStr) != "" {
				add(asStr)
				continue
			}
			var sub map[string]json.RawMessage
			if json.Unmarshal(elem, &sub) == nil && sub != nil {
				for sk, sraw := range sub {
					if isWriteObjectPathKey(sk) {
						var v string
						if json.Unmarshal(sraw, &v) == nil && strings.TrimSpace(v) != "" {
							add(v)
						}
					}
				}
			}
		}
	}
}

func isWriteObjectPathKey(key string) bool {
	if harness.ToolPathKey(key) {
		return true
	}
	switch strings.ToLower(strings.TrimSpace(key)) {
	case "old_path", "oldpath", "new_path", "newpath",
		"source_path", "sourcepath", "destination_path", "destinationpath",
		"dest_path", "destpath", "from", "to", "src", "dst":
		return true
	default:
		return false
	}
}

func cleanExtractedToolPath(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if strings.HasPrefix(s, "file://") {
		if u, err := url.Parse(s); err == nil && u.Path != "" {
			s = u.Path
			if runtime.GOOS == "windows" && len(s) >= 3 && s[0] == '/' && s[2] == ':' {
				s = s[1:]
			}
		}
	}
	return strings.TrimSpace(s)
}

func resolveVirtualProjectEditTarget(
	ctx context.Context,
	pm contracts.ProjectManager,
	projectID string,
	projectionDir string,
	rawPath string,
) (ResolvedEditTarget, bool) {
	details, err := pm.GetProject(ctx, projectID)
	if err != nil || details == nil {
		return ResolvedEditTarget{}, false
	}
	var activeMounts []*contracts.ProjectMountRecord
	mountByID := make(map[string]*contracts.ProjectMountRecord, len(details.Mounts))
	for _, m := range details.Mounts {
		if m == nil || m.Status == contracts.MountStatusDetached || strings.TrimSpace(m.ActiveTargetPath) == "" {
			continue
		}
		activeMounts = append(activeMounts, m)
		mountByID[m.MountID] = m
	}
	if len(activeMounts) == 0 {
		return ResolvedEditTarget{}, false
	}

	// 优先组合预加载解析器（atUnixMs=0 仅针对当前活跃挂载）。
	var resolveVirtual func(input string) (contracts.PathTranslationResult, error)
	if factory, ok := pm.(preloadedVirtualPathResolverFactory); ok {
		if fn, rErr := factory.NewVirtualPathResolver(ctx, projectID); rErr == nil && fn != nil {
			resolveVirtual = func(input string) (contracts.PathTranslationResult, error) {
				return fn(input, 0)
			}
		}
	}
	if resolveVirtual == nil {
		resolveVirtual = func(input string) (contracts.PathTranslationResult, error) {
			return pm.TranslateVirtualToReal(ctx, projectID, input, 0)
		}
	}

	// 1. 尝试虚拟路径 -> 真实路径（直接匹配或拼接 projectionDir）。
	candidates := []string{rawPath}
	if !filepath.IsAbs(rawPath) && strings.TrimSpace(projectionDir) != "" {
		candidates = append(candidates, filepath.Join(projectionDir, filepath.FromSlash(rawPath)))
	}
	for _, cand := range candidates {
		res, rErr := resolveVirtual(cand)
		if rErr == nil && res.Matched && strings.TrimSpace(res.TranslatedPath) != "" {
			if m := mountByID[res.MountID]; m != nil {
				if target, ok := resolveSingleRepoEditTarget(ctx, m.ActiveTargetPath, m.MountID, res.TranslatedPath); ok {
					return target, true
				}
			}
		}
	}

	// 2. 引擎已 realpath 展开为物理绝对路径时，经 TranslateRealToVirtual 反查所属活跃挂载。
	if filepath.IsAbs(rawPath) {
		if tr, tErr := pm.TranslateRealToVirtual(ctx, projectID, rawPath); tErr == nil && tr.Matched {
			if m := mountByID[tr.MountID]; m != nil {
				if target, ok := resolveSingleRepoEditTarget(ctx, m.ActiveTargetPath, m.MountID, rawPath); ok {
					return target, true
				}
			}
		}
		// 容错：尝试直接匹配已规范化的活跃挂载物理前缀（处理新建文件父链尚含软链别名情形）。
		for _, m := range activeMounts {
			if target, ok := resolveSingleRepoEditTarget(ctx, m.ActiveTargetPath, m.MountID, rawPath); ok {
				return target, true
			}
		}
		return ResolvedEditTarget{}, false
	}

	// 3. 单活跃挂载省略 <alias>/ 相对路径兜底。
	if len(activeMounts) == 1 {
		m := activeMounts[0]
		return resolveSingleRepoEditTarget(ctx, m.ActiveTargetPath, m.MountID, rawPath)
	}
	return ResolvedEditTarget{}, false
}

func resolveSingleRepoEditTarget(ctx context.Context, baseDir, mountKey, rawPath string) (ResolvedEditTarget, bool) {
	isGit, topLevel, _, _, err := workspace.ResolveGitRepoDirs(ctx, baseDir)
	if err != nil || !isGit || topLevel == "" {
		return ResolvedEditTarget{}, false
	}

	resolvedBase := baseDir
	if realBase, rErr := filepath.EvalSymlinks(baseDir); rErr == nil {
		resolvedBase = filepath.Clean(realBase)
	} else {
		resolvedBase = filepath.Clean(baseDir)
	}

	var absTarget string
	if filepath.IsAbs(rawPath) {
		absTarget = resolvePathPreserveMissingTail(rawPath)
	} else {
		absTarget = resolvePathPreserveMissingTail(filepath.Join(resolvedBase, filepath.FromSlash(rawPath)))
	}

	rel, err := filepath.Rel(topLevel, absTarget)
	if err != nil {
		return ResolvedEditTarget{}, false
	}
	relSlash := filepath.ToSlash(rel)
	relSlash = path.Clean(relSlash)
	if relSlash == "" || relSlash == "." || relSlash == ".." || strings.HasPrefix(relSlash, "../") || strings.HasPrefix(relSlash, "/") {
		return ResolvedEditTarget{}, false
	}
	for _, seg := range strings.Split(relSlash, "/") {
		if strings.EqualFold(seg, ".git") {
			return ResolvedEditTarget{}, false
		}
	}
	if mountKey == "" {
		mountKey = "primary"
	}
	return ResolvedEditTarget{
		RepoRoot: topLevel,
		MountKey: mountKey,
		RelPath:  relSlash,
	}, true
}

// resolvePathPreserveMissingTail 解析已存在前缀的符号链接（例如 macOS /var -> /private/var），
// 同时保留尚不存在的新建文件尾部组件。
func resolvePathPreserveMissingTail(raw string) string {
	cleaned := filepath.Clean(raw)
	if resolved, err := filepath.EvalSymlinks(cleaned); err == nil {
		return filepath.Clean(resolved)
	}
	var tail []string
	cur := cleaned
	for {
		parent := filepath.Dir(cur)
		if parent == cur {
			return cleaned
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
		if resolved, err := filepath.EvalSymlinks(cur); err == nil {
			parts := make([]string, 0, len(tail)+1)
			parts = append(parts, filepath.Clean(resolved))
			for i := len(tail) - 1; i >= 0; i-- {
				parts = append(parts, tail[i])
			}
			return filepath.Clean(filepath.Join(parts...))
		}
	}
}

func firstNonBlankPath(paths ...string) string {
	for _, p := range paths {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			if _, err := os.Stat(trimmed); err == nil {
				return trimmed
			}
		}
	}
	for _, p := range paths {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
