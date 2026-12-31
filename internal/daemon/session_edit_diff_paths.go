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
// 覆盖 Claude Code、Codex（含 file_change / apply_patch）、Pi、Bamboo、Antigravity 与 ACP（含人类标题与 edit/delete/move）。
func IsWriteFileToolName(canonicalToolName, rawToolName string) bool {
	return IsWriteFileToolCall(canonicalToolName, rawToolName, "")
}

// IsWriteFileToolCall 结合工具规范名、原始显示名与标准化语义类别（如 ACP ToolKind: edit/delete/move）
// 判断当前调用是否属于写文件类工具。
func IsWriteFileToolCall(canonicalToolName, rawToolName, toolKind string) bool {
	if isWriteToolKind(toolKind) {
		return true
	}
	if isWriteToolName(canonicalToolName) {
		return true
	}
	if isWriteToolName(rawToolName) {
		return true
	}
	return false
}

// ExtractWriteToolTargetPaths 从写文件工具的原始入参 JSON（与可选输出文本）中提取全部目标文件路径。
//
// 完整覆盖六大引擎格式（design/0098 §5.1）：
//   - Claude Code：write / edit / multiedit / notebookedit（含 notebook_path）；
//   - Codex：file_change（解析顶层对象 changes[].path 及完成帧顶层 JSON 数组输出兜底）与 apply_patch（全文扫描全部多文件头）；
//   - Pi / Bamboo / Antigravity：write / edit / write_file / edit_file / write_to_file / replace_file_content / multi_replace_file_content / str_replace_editor / create_file 等；
//   - ACP（25 款驱动）：具名写工具、人类标题（如 "Edit src/app.ts"）与 edit/delete/move Kind，解析顶层路径键、locations[]、files[] 与 Content.Diff。
func ExtractWriteToolTargetPaths(canonicalToolName, rawToolName, rawArgsJSON, rawOutput string) []string {
	return ExtractWriteToolTargetPathsWithHint(canonicalToolName, rawToolName, "", rawArgsJSON, rawOutput, nil)
}

// ExtractWriteToolTargetPathsWithHint 在 [ExtractWriteToolTargetPaths] 基础上结合标准化 toolKind
// （如 ACP ToolKindEdit）与结构化 extraPaths（多 Locations / Content.Diff.Path / fs/write_text_file）提取全部目标路径。
func ExtractWriteToolTargetPathsWithHint(
	canonicalToolName, rawToolName, toolKind, rawArgsJSON, rawOutput string,
	extraPaths []string,
) []string {
	if !IsWriteFileToolCall(canonicalToolName, rawToolName, toolKind) {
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

	for _, p := range extraPaths {
		addPath(p)
	}

	canon := normalizeWriteToolToken(canonicalToolName)
	rawTok := normalizeWriteToolToken(rawToolName)
	isApplyPatch := isPatchToolName(canon) || isPatchToolName(rawTok) ||
		strings.Contains(strings.ToLower(strings.TrimSpace(rawToolName)), "apply patch")
	isFileChange := canon == "file_change" || rawTok == "file_change" ||
		strings.Contains(strings.ToLower(strings.TrimSpace(rawToolName)), "file change")

	if isApplyPatch {
		for _, p := range extractApplyPatchPaths(rawArgsJSON) {
			addPath(p)
		}
	}

	extractJSONWritePaths(rawArgsJSON, addPath)

	if trimmedOut := strings.TrimSpace(rawOutput); trimmedOut != "" {
		if isFileChange || len(out) == 0 {
			extractJSONWritePaths(trimmedOut, addPath)
		}
		if isApplyPatch || len(out) == 0 {
			for _, p := range extractApplyPatchPaths(trimmedOut) {
				addPath(p)
			}
			for _, p := range extractACPDiffOutputPaths(trimmedOut) {
				addPath(p)
			}
			if len(out) == 0 {
				for _, p := range extractWriteToolOutputSummaryPaths(trimmedOut) {
					addPath(p)
				}
			}
		}
	}

	if len(out) == 0 {
		for _, p := range extractPathsFromHumanToolTitle(rawToolName) {
			addPath(p)
		}
		if len(out) == 0 && canonicalToolName != rawToolName {
			for _, p := range extractPathsFromHumanToolTitle(canonicalToolName) {
				addPath(p)
			}
		}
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

	// 2. 单仓 / Worktree 会话解析链路：相对路径按 WorktreePath -> EffectiveCWD -> WorkspaceRoot，
	// 授权边界锚定在 WorktreePath -> WorkspaceRoot -> EffectiveCWD。
	baseDir := firstNonBlankPath(sess.WorktreePath, sess.EffectiveCWD, sess.WorkspaceRoot)
	if baseDir == "" {
		return ResolvedEditTarget{}, false
	}
	boundaryDir := firstNonBlankPath(sess.WorktreePath, sess.WorkspaceRoot, sess.EffectiveCWD)
	return resolveSingleRepoEditTarget(ctx, baseDir, boundaryDir, "primary", cleaned)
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

func isWriteToolKind(kind string) bool {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case "edit", "delete", "move":
		return true
	default:
		return false
	}
}

func isPatchToolName(tok string) bool {
	switch tok {
	case "apply_patch", "patch", "patch_file", "apply_diff":
		return true
	default:
		return false
	}
}

func isWriteToolName(name string) bool {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return false
	}
	if isCanonicalWriteTool(normalizeWriteToolToken(trimmed)) {
		return true
	}
	lower := strings.ToLower(trimmed)
	if lower == "apply patch" || lower == "file change" ||
		strings.HasPrefix(lower, "apply patch ") || strings.HasPrefix(lower, "file change ") {
		return true
	}
	fields := strings.Fields(trimmed)
	if len(fields) < 2 {
		return false
	}
	first := strings.ToLower(strings.TrimRight(fields[0], ":;,"))
	// 兼容 ACP Title 前导执行动词（如 "Run edit_file" / "Call write_file"）。
	switch first {
	case "run", "call", "execute", "invoke", "use":
		if isCanonicalWriteTool(normalizeWriteToolToken(strings.TrimRight(fields[1], ":;,"))) {
			return true
		}
	}
	// 兼容 ACP 人类标题写动词 + 文件/路径（如 "Edit src/app.ts" / "Write file docs/a.md" / "Update foo.go"），
	// 同时屏蔽非文件领域词（steps/plan/task/todo/issue/pr/automation/session/tag 等）。
	if !isHumanWriteTitleVerb(first) {
		return false
	}
	second := strings.ToLower(strings.Trim(fields[1], ":;,`'\"()[]"))
	if isNonFileTitleObject(second) {
		return false
	}
	if second == "file" || second == "files" || second == "patch" || second == "diff" {
		return true
	}
	return len(extractPathsFromHumanToolTitle(trimmed)) > 0
}

func isHumanWriteTitleVerb(word string) bool {
	switch word {
	case "edit", "editing", "edited",
		"write", "writing", "wrote", "written",
		"create", "creating", "created",
		"update", "updating", "updated",
		"patch", "patching", "patched",
		"replace", "replacing", "replaced",
		"modify", "modifying", "modified",
		"delete", "deleting", "deleted",
		"remove", "removing", "removed",
		"move", "moving", "moved",
		"rename", "renaming", "renamed":
		return true
	default:
		return false
	}
}

func isNonFileTitleObject(word string) bool {
	switch word {
	case "step", "steps", "plan", "plans", "task", "tasks", "todo", "todos",
		"issue", "issues", "pr", "pull", "comment", "comments",
		"automation", "automations", "session", "sessions", "subsession", "subsessions",
		"tag", "tags", "title", "memory", "memories", "artifact", "artifacts":
		return true
	default:
		return false
	}
}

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
		"file_change", "apply_patch", "patch", "apply_diff",
		"write_file", "writefile", "edit_file", "editfile",
		"write_to_file", "write_text_file",
		"replace_file_content", "multi_replace_file_content",
		"str_replace", "str_replace_editor", "str_replace_based_edit_tool",
		"create_file", "createfile", "delete_file", "remove_file",
		"rename_file", "move_file", "patch_file",
		"update_file", "modify_file", "append_file", "save_file",
		"file_write", "file_edit",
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
		for k, raw := range obj {
			switch strings.ToLower(strings.TrimSpace(k)) {
			case "patch", "patchtext", "patch_text", "input", "content", "diff", "unified_diff", "unifieddiff", "raw_input", "rawinput", "text":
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
			matchedCodexHeader := false
			for _, pfx := range prefixes {
				if strings.HasPrefix(line, pfx) {
					if candidate := strings.TrimSpace(strings.TrimPrefix(line, pfx)); candidate != "" {
						out = append(out, candidate)
					}
					matchedCodexHeader = true
					break
				}
			}
			if matchedCodexHeader {
				continue
			}
			if strings.HasPrefix(line, "diff --git ") {
				fields := strings.Fields(line)
				if len(fields) >= 4 {
					src := strings.TrimPrefix(fields[2], "a/")
					if src != "" && src != "/dev/null" {
						out = append(out, src)
					}
					dst := strings.TrimPrefix(fields[3], "b/")
					if dst != "" && dst != "/dev/null" {
						out = append(out, dst)
					}
				}
				continue
			}
			if strings.HasPrefix(line, "--- ") {
				rest := strings.TrimSpace(strings.TrimPrefix(line, "--- "))
				if tabIdx := strings.IndexByte(rest, '\t'); tabIdx >= 0 {
					rest = strings.TrimSpace(rest[:tabIdx])
				}
				rest = strings.TrimPrefix(rest, "a/")
				if rest != "" && rest != "/dev/null" {
					out = append(out, rest)
				}
				continue
			}
			if strings.HasPrefix(line, "+++ ") {
				rest := strings.TrimSpace(strings.TrimPrefix(line, "+++ "))
				if tabIdx := strings.IndexByte(rest, '\t'); tabIdx >= 0 {
					rest = strings.TrimSpace(rest[:tabIdx])
				}
				rest = strings.TrimPrefix(rest, "b/")
				if rest != "" && rest != "/dev/null" {
					out = append(out, rest)
				}
			}
		}
	}
	return out
}

func extractACPDiffOutputPaths(rawOutput string) []string {
	var out []string
	for _, line := range strings.Split(rawOutput, "\n") {
		line = strings.TrimSpace(strings.TrimSuffix(line, "\r"))
		if !strings.HasPrefix(line, "diff ") || strings.HasPrefix(line, "diff --") {
			continue
		}
		candidate := strings.TrimSpace(strings.TrimPrefix(line, "diff "))
		if looksLikeFilePathToken(candidate) {
			out = append(out, candidate)
		}
	}
	return out
}

// extractWriteToolOutputSummaryPaths 在入参完全缺失时，从常见写工具完成摘要文本
// （如 "Applied 8 edits in /abs/path/a.ts (+10/-2 lines)."、"Made 1 replacement in /abs/path/b.go starting at line 12"、
// "Wrote /abs/path/c.md"）中保守提取明确文件路径。
func extractWriteToolOutputSummaryPaths(rawOutput string) []string {
	var out []string
	lines := strings.Split(rawOutput, "\n")
	if len(lines) > 12 {
		lines = lines[:12]
	}
	for _, line := range lines {
		fields := strings.Fields(strings.TrimSpace(line))
		if len(fields) < 2 {
			continue
		}
		for i, f := range fields {
			tok := strings.Trim(f, "'\"`(),;[]")
			tok = strings.TrimRight(tok, ".:;,")
			if tok == "" {
				continue
			}
			// 仅提取明显带路径分隔符的候选，或紧随 "in" / "to" / 写动词后的文件 token，防止把普通英文句误当路径。
			hasSep := strings.Contains(tok, "/") || strings.Contains(tok, "\\")
			if !hasSep {
				if i == 0 {
					continue
				}
				prev := strings.ToLower(strings.TrimRight(fields[i-1], ":;,"))
				if prev != "in" && prev != "to" && prev != "file" && !isHumanWriteTitleVerb(prev) {
					continue
				}
			}
			if looksLikeFilePathToken(tok) {
				out = append(out, tok)
			}
		}
	}
	return out
}

func extractPathsFromHumanToolTitle(raw string) []string {
	fields := strings.Fields(strings.TrimSpace(raw))
	if len(fields) < 2 {
		return nil
	}
	var out []string
	for _, f := range fields[1:] {
		tok := strings.Trim(f, "'\"`(),;[]")
		if tok == "" {
			continue
		}
		lowerTok := strings.ToLower(tok)
		if lowerTok == "file" || lowerTok == "files" || lowerTok == "in" || lowerTok == "to" || lowerTok == "from" || lowerTok == "->" {
			continue
		}
		if colonIdx := strings.LastIndexByte(tok, ':'); colonIdx > 1 {
			suffix := tok[colonIdx+1:]
			allDigits := len(suffix) > 0
			for i := 0; i < len(suffix); i++ {
				if suffix[i] < '0' || suffix[i] > '9' {
					allDigits = false
					break
				}
			}
			if allDigits {
				tok = tok[:colonIdx]
			}
		}
		if looksLikeFilePathToken(tok) {
			out = append(out, tok)
		}
	}
	return out
}

func looksLikeFilePathToken(candidate string) bool {
	if candidate == "" || strings.ContainsAny(candidate, " \t\r\n") {
		return false
	}
	if strings.HasPrefix(candidate, "http://") || strings.HasPrefix(candidate, "https://") {
		return false
	}
	if strings.HasPrefix(candidate, "+") || strings.HasPrefix(candidate, "-") || strings.HasSuffix(candidate, "/") || strings.HasSuffix(candidate, "\\") {
		return false
	}
	if strings.Contains(candidate, "/") || strings.Contains(candidate, "\\") {
		hasAlphaOrNonASCII := false
		for i := 0; i < len(candidate); i++ {
			c := candidate[i]
			if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c >= 0x80 {
				hasAlphaOrNonASCII = true
				break
			}
		}
		return hasAlphaOrNonASCII
	}
	dot := strings.LastIndexByte(candidate, '.')
	if dot <= 0 || dot >= len(candidate)-1 {
		return false
	}
	ext := candidate[dot+1:]
	if len(ext) > 12 {
		return false
	}
	for i := 0; i < len(ext); i++ {
		c := ext[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')) {
			return false
		}
	}
	return true
}

func extractJSONWritePaths(rawJSON string, add func(string)) {
	extractJSONWritePathsDepth(rawJSON, add, 0)
}

func extractJSONWritePathsDepth(rawJSON string, add func(string), depth int) {
	if depth > 2 {
		return
	}
	trimmed := strings.TrimSpace(rawJSON)
	if trimmed == "" || trimmed == "{}" || trimmed == "[]" || trimmed == "null" {
		return
	}
	// 兼容顶层 JSON 数组（例如 Codex file_change 完成帧直接序列化 []codexFileChangeEntry）。
	if strings.HasPrefix(trimmed, "[") {
		var elems []json.RawMessage
		if json.Unmarshal([]byte(trimmed), &elems) != nil {
			return
		}
		extractWritePathsFromJSONArray(elems, add)
		return
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil || obj == nil {
		return
	}

	// 1. 顶层单路径键 + 2. 多文件数组键 + 3. 嵌套包装键（全部大小写不敏感，兼容 Antigravity PascalCase Schema）。
	for k, raw := range obj {
		if isWriteObjectPathKey(k) {
			var s string
			if json.Unmarshal(raw, &s) == nil && strings.TrimSpace(s) != "" {
				add(s)
			}
			continue
		}
		switch strings.ToLower(strings.TrimSpace(k)) {
		case "changes", "files", "locations", "edits", "paths", "targets":
			var elems []json.RawMessage
			if json.Unmarshal(raw, &elems) == nil {
				extractWritePathsFromJSONArray(elems, add)
			}
		case "arguments", "params", "input", "args", "raw_input", "rawinput":
			var nestedStr string
			if json.Unmarshal(raw, &nestedStr) == nil {
				extractJSONWritePathsDepth(nestedStr, add, depth+1)
			} else {
				extractJSONWritePathsDepth(string(raw), add, depth+1)
			}
		}
	}
}

func extractWritePathsFromJSONArray(elems []json.RawMessage, add func(string)) {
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

func isWriteObjectPathKey(key string) bool {
	if harness.ToolPathKey(key) {
		return true
	}
	switch strings.ToLower(strings.TrimSpace(key)) {
	case "old_path", "oldpath", "new_path", "newpath",
		"source_path", "sourcepath", "destination_path", "destinationpath",
		"dest_path", "destpath", "file_uri", "fileuri", "document_uri", "documenturi",
		"from", "to", "src", "dst":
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
				targetInput := res.TranslatedPath
				if m.IsTempClone() {
					// temp_clone 的 TranslateVirtualToReal 返回脱敏的 <mount_alias>/<rel>，
					// 须先剥离 <mount_alias> 取得仓内相对路径，防止 resolveSingleRepoEditTarget 双叠 <alias>/<alias>/...（design/0105 §1）。
					if _, authMount, mountRel, authErr := pm.ResolveAuthorizedMountPath(ctx, cand); authErr == nil &&
						authMount != nil && authMount.MountID == m.MountID && strings.TrimSpace(mountRel) != "" {
						targetInput = mountRel
					} else if mountRel, ok := extractTempCloneMountRelPath(res.TranslatedPath, firstNonEmpty(res.MountAlias, m.MountAlias)); ok {
						targetInput = mountRel
					} else {
						continue
					}
				}
				if target, ok := resolveSingleRepoEditTarget(ctx, m.ActiveTargetPath, m.ActiveTargetPath, m.MountID, targetInput); ok {
					return target, true
				}
			}
		}
	}

	// 2. 引擎已 realpath 展开为物理绝对路径时，经 TranslateRealToVirtual 反查所属活跃挂载。
	if filepath.IsAbs(rawPath) {
		if tr, tErr := pm.TranslateRealToVirtual(ctx, projectID, rawPath); tErr == nil && tr.Matched {
			if m := mountByID[tr.MountID]; m != nil {
				if target, ok := resolveSingleRepoEditTarget(ctx, m.ActiveTargetPath, m.ActiveTargetPath, m.MountID, rawPath); ok {
					return target, true
				}
			}
		}
		// 容错：尝试直接匹配已规范化的活跃挂载物理前缀（处理新建文件父链尚含软链别名情形）。
		for _, m := range activeMounts {
			if target, ok := resolveSingleRepoEditTarget(ctx, m.ActiveTargetPath, m.ActiveTargetPath, m.MountID, rawPath); ok {
				return target, true
			}
		}
		return ResolvedEditTarget{}, false
	}

	// 3. 单活跃挂载省略 <alias>/ 相对路径兜底；多活跃挂载时若恰好唯一一个活跃挂载磁盘存在该相对文件亦精准归属。
	if len(activeMounts) == 1 {
		m := activeMounts[0]
		return resolveSingleRepoEditTarget(ctx, m.ActiveTargetPath, m.ActiveTargetPath, m.MountID, rawPath)
	}
	var uniqueTarget ResolvedEditTarget
	matchCount := 0
	for _, m := range activeMounts {
		target, ok := resolveSingleRepoEditTarget(ctx, m.ActiveTargetPath, m.ActiveTargetPath, m.MountID, rawPath)
		if !ok {
			continue
		}
		if _, statErr := os.Lstat(filepath.Join(target.RepoRoot, filepath.FromSlash(target.RelPath))); statErr == nil {
			uniqueTarget = target
			matchCount++
			if matchCount > 1 {
				break
			}
		}
	}
	if matchCount == 1 {
		return uniqueTarget, true
	}
	return ResolvedEditTarget{}, false
}

func resolveSingleRepoEditTarget(ctx context.Context, baseDir, boundaryDir, mountKey, rawPath string) (ResolvedEditTarget, bool) {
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

	// 强校验授权目录边界：虚拟项目挂载 Monorepo 子目录时，严禁越界至同仓未授权兄弟目录或被其他挂载抢先归属。
	if strings.TrimSpace(boundaryDir) != "" {
		resolvedBoundary := boundaryDir
		if realBound, bErr := filepath.EvalSymlinks(boundaryDir); bErr == nil {
			resolvedBoundary = filepath.Clean(realBound)
		} else {
			resolvedBoundary = filepath.Clean(boundaryDir)
		}
		boundRel, bErr := filepath.Rel(resolvedBoundary, absTarget)
		if bErr != nil {
			return ResolvedEditTarget{}, false
		}
		boundRelSlash := path.Clean(filepath.ToSlash(boundRel))
		if boundRelSlash == "" || boundRelSlash == "." || boundRelSlash == ".." ||
			strings.HasPrefix(boundRelSlash, "../") || strings.HasPrefix(boundRelSlash, "/") {
			return ResolvedEditTarget{}, false
		}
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

// extractTempCloneMountRelPath 从 temp_clone 的脱敏展示路径（<mount_alias>/<rel>）中剥离 <mount_alias> 前缀，
// 还原仓内相对文件路径，供 resolveSingleRepoEditTarget 在实体目录上精确定位目标文件（design/0105 §1）。
func extractTempCloneMountRelPath(translatedPath, mountAlias string) (string, bool) {
	clean := strings.TrimPrefix(filepath.ToSlash(strings.TrimSpace(translatedPath)), "./")
	alias := strings.Trim(strings.TrimSpace(mountAlias), `/\`)
	if clean == "" || alias == "" {
		return "", false
	}
	if strings.EqualFold(clean, alias) {
		return "", false
	}
	prefix := alias + "/"
	if len(clean) > len(prefix) && strings.EqualFold(clean[:len(prefix)], prefix) {
		rel := strings.TrimLeft(clean[len(prefix):], "/")
		if rel != "" {
			return rel, true
		}
	}
	return "", false
}
