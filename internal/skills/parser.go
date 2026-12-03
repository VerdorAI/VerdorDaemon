package skills

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// Skill 名称安全校验与 Frontmatter 解析
// ==============================

const (
	skillDocFilename      = "SKILL.md"
	skillReferencesDir    = "references"
	maxSkillNameLength    = 128
	maxDescriptionRunes   = 300
	maxReferenceWalkDepth = 2
	maxReferenceEntries   = 256
)

// ValidateSkillName 严格校验 Skill 标识名称的合法性，阻断空串、路径穿越与控制字符。
func ValidateSkillName(name string) error {
	if name == "" {
		return fmt.Errorf("%w: skill name cannot be empty", contracts.ErrInvalidArgument)
	}
	if strings.TrimSpace(name) != name {
		return fmt.Errorf("%w: skill name %q cannot have leading or trailing whitespace", contracts.ErrInvalidArgument, name)
	}
	if len(name) > maxSkillNameLength {
		return fmt.Errorf("%w: skill name %q exceeds max length %d", contracts.ErrInvalidArgument, name, maxSkillNameLength)
	}
	if name == "." || name == ".." {
		return fmt.Errorf("%w: skill name %q is forbidden", contracts.ErrInvalidArgument, name)
	}
	for _, r := range name {
		if r == '/' || r == '\\' || r == ':' || r == 0 || r < 0x20 || r == 0x7f || unicode.IsControl(r) {
			return fmt.Errorf("%w: skill name %q contains forbidden character", contracts.ErrInvalidArgument, name)
		}
	}
	return nil
}

// parseSkillMarkdown 解析 SKILL.md 的 YAML Frontmatter（name 与单行 description）。
// 当不存在 Frontmatter 或未声明 description 时，退化提取正文首段非空文本作为单行摘要。
func parseSkillMarkdown(content string) (name, description string) {
	trimmed := strings.TrimPrefix(content, "\uFEFF") // 兼容 UTF-8 BOM
	lines := strings.Split(strings.ReplaceAll(trimmed, "\r\n", "\n"), "\n")
	if len(lines) == 0 {
		return "", ""
	}

	bodyStart := 0
	if strings.TrimSpace(lines[0]) == "---" {
		endIdx := -1
		for i := 1; i < len(lines); i++ {
			t := strings.TrimSpace(lines[i])
			if t == "---" || t == "..." {
				endIdx = i
				break
			}
		}
		if endIdx > 0 {
			name, description = parseYAMLFrontmatterLines(lines[1:endIdx])
			bodyStart = endIdx + 1
		}
	}

	name = strings.TrimSpace(name)
	description = normalizeSingleLineDescription(description)
	if description == "" {
		description = extractFallbackDescription(lines[bodyStart:])
	}
	return name, description
}

// ==============================
// 私有 YAML 轻量解析与安全目录检查助手
// ==============================

func parseYAMLFrontmatterLines(lines []string) (name, description string) {
	var (
		inBlockKey string
		blockLines []string
	)
	flushBlock := func() {
		if inBlockKey == "" {
			return
		}
		joined := strings.TrimSpace(strings.Join(blockLines, " "))
		switch inBlockKey {
		case "name":
			name = joined
		case "description":
			description = joined
		}
		inBlockKey = ""
		blockLines = nil
	}

	for _, rawLine := range lines {
		trimmed := strings.TrimSpace(rawLine)
		if inBlockKey != "" {
			if trimmed == "" {
				continue
			}
			if strings.HasPrefix(rawLine, " ") || strings.HasPrefix(rawLine, "\t") {
				blockLines = append(blockLines, trimmed)
				continue
			}
			flushBlock()
		}

		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		colonIdx := strings.IndexByte(rawLine, ':')
		if colonIdx <= 0 {
			continue
		}
		key := strings.ToLower(strings.TrimSpace(rawLine[:colonIdx]))
		val := strings.TrimSpace(rawLine[colonIdx+1:])
		if key != "name" && key != "description" {
			continue
		}
		if val == "|" || val == ">" || val == "|-" || val == ">-" || val == "|+" || val == ">+" {
			inBlockKey = key
			blockLines = nil
			continue
		}
		unquoted := unquoteYAMLScalar(val)
		switch key {
		case "name":
			name = unquoted
		case "description":
			description = unquoted
		}
	}
	flushBlock()
	return name, description
}

func unquoteYAMLScalar(val string) string {
	val = strings.TrimSpace(val)
	if len(val) >= 2 {
		if (val[0] == '"' && val[len(val)-1] == '"') || (val[0] == '\'' && val[len(val)-1] == '\'') {
			return strings.TrimSpace(val[1 : len(val)-1])
		}
	}
	return val
}

func normalizeSingleLineDescription(raw string) string {
	fields := strings.Fields(raw)
	if len(fields) == 0 {
		return ""
	}
	joined := strings.Join(fields, " ")
	return truncateRunes(joined, maxDescriptionRunes)
}

func extractFallbackDescription(bodyLines []string) string {
	var (
		paraLines []string
		heading   string
		inFence   bool
	)
	for _, rawLine := range bodyLines {
		t := strings.TrimSpace(rawLine)
		if strings.HasPrefix(t, "```") || strings.HasPrefix(t, "~~~") {
			inFence = !inFence
			continue
		}
		if inFence {
			continue
		}
		if t == "" {
			if len(paraLines) > 0 {
				break
			}
			continue
		}
		if strings.HasPrefix(t, "#") {
			if heading == "" && len(paraLines) == 0 {
				heading = strings.TrimSpace(strings.TrimLeft(t, "#"))
			}
			if len(paraLines) > 0 {
				break
			}
			continue
		}
		paraLines = append(paraLines, t)
	}
	if len(paraLines) > 0 {
		return normalizeSingleLineDescription(strings.Join(paraLines, " "))
	}
	return normalizeSingleLineDescription(heading)
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	var b strings.Builder
	count := 0
	for _, r := range s {
		if count >= maxRunes-1 {
			break
		}
		b.WriteRune(r)
		count++
	}
	b.WriteRune('…')
	return b.String()
}

// readSkillFileBounded 使用已打开的 os.Root 在单次硬上限内安全读取目标相对路径文件。
func readSkillFileBounded(root *os.Root, relPath string, maxBytes int64) (content string, truncated bool, err error) {
	f, err := root.Open(relPath)
	if err != nil {
		return "", false, err
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return "", false, err
	}
	if info.IsDir() {
		return "", false, fmt.Errorf("%w: target %q is a directory", contracts.ErrInvalidArgument, relPath)
	}

	raw, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return "", false, err
	}
	if int64(len(raw)) > maxBytes {
		truncated = true
		raw = trimUTF8Boundary(raw[:maxBytes])
	}
	return string(raw), truncated, nil
}

// trimUTF8Boundary 在字节截断点切碎末尾多字节 UTF-8 码点时安全回退最多 3 字节。
func trimUTF8Boundary(b []byte) []byte {
	for i := 0; i < 3 && len(b) > 0; i++ {
		if utf8.Valid(b) {
			return b
		}
		b = b[:len(b)-1]
	}
	return b
}

// listReferencesInRoot 在 os.OpenRoot 沙箱内列出 references/ 下最多 2 层的可读常规文件相对路径。
func listReferencesInRoot(root *os.Root) []string {
	info, err := root.Stat(skillReferencesDir)
	if err != nil || !info.IsDir() {
		return nil
	}

	var refs []string
	var walk func(relDir string, depth int)
	walk = func(relDir string, depth int) {
		if depth > maxReferenceWalkDepth || len(refs) >= maxReferenceEntries {
			return
		}
		dirFile, openErr := root.Open(relDir)
		if openErr != nil {
			return
		}
		entries, readErr := dirFile.ReadDir(-1)
		_ = dirFile.Close()
		if readErr != nil {
			return
		}
		for _, entry := range entries {
			if len(refs) >= maxReferenceEntries {
				return
			}
			entryName := entry.Name()
			if entryName == "" || entryName == "." || entryName == ".." {
				continue
			}
			childRel := path.Join(relDir, entryName)
			// 通过 root.Stat 验证子项未逃逸出 skillDir；指向外部的符号链接会被 os.OpenRoot 拒绝。
			stat, statErr := root.Stat(childRel)
			if statErr != nil {
				continue
			}
			if stat.IsDir() {
				if depth < maxReferenceWalkDepth {
					walk(childRel, depth+1)
				}
				continue
			}
			if stat.Mode().IsRegular() {
				refs = append(refs, childRel)
			}
		}
	}

	walk(skillReferencesDir, 1)
	sort.Strings(refs)
	return refs
}

// sanitizeSkillResourcePath 校验并归一化 verdor_read_skill 传入的 resourcePath，
// 严格限制仅允许读取 "SKILL.md" 或 "references/" 子树内的相对路径，
// 拒绝绝对路径、Windows 盘符、NUL 字节、任意 ".." 穿越段及同目录下其他非参考文件。
func sanitizeSkillResourcePath(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return skillDocFilename, nil
	}
	if strings.ContainsRune(trimmed, 0) {
		return "", fmt.Errorf("%w: resourcePath contains NUL byte", contracts.ErrInvalidArgument)
	}
	if filepath.IsAbs(trimmed) || strings.HasPrefix(trimmed, "/") || strings.HasPrefix(trimmed, `\`) || isWindowsDrivePath(trimmed) {
		return "", fmt.Errorf("%w: resourcePath %q must be a relative path", contracts.ErrInvalidArgument, raw)
	}

	slashed := strings.ReplaceAll(trimmed, `\`, "/")
	for _, seg := range strings.Split(slashed, "/") {
		if seg == ".." {
			return "", fmt.Errorf("%w: resourcePath %q contains path traversal", contracts.ErrInvalidArgument, raw)
		}
	}

	cleaned := path.Clean(slashed)
	if cleaned == "." || cleaned == ".." || cleaned == "" || strings.HasPrefix(cleaned, "/") || strings.HasPrefix(cleaned, "../") {
		return "", fmt.Errorf("%w: invalid resourcePath %q", contracts.ErrInvalidArgument, raw)
	}
	if cleaned != skillDocFilename && !strings.HasPrefix(cleaned, skillReferencesDir+"/") {
		return "", fmt.Errorf("%w: resourcePath %q must be %q or under %q/", contracts.ErrInvalidArgument, raw, skillDocFilename, skillReferencesDir)
	}
	return cleaned, nil
}

// scanSkillDirEntries 扫描 <baseDir>/<skill-name>/SKILL.md 单层技能目录。
// 所有目录名与解析出的 Skill 名均强制经过 ValidateSkillName 校验，且全程经由 os.OpenRoot(baseDir)
// 向下打开子目录与 SKILL.md，严防符号链接逃逸出受信任的来源根目录。
func scanSkillDirEntries(baseDir, scope, sourceRepoID string) ([]contracts.SkillRecord, error) {
	info, err := os.Stat(baseDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("stat skills dir %q: %w", baseDir, err)
	}
	if !info.IsDir() {
		return nil, nil
	}

	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		absBase = filepath.Clean(baseDir)
	}
	baseRoot, err := os.OpenRoot(absBase)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("open skills root %q: %w", absBase, err)
	}
	defer func() { _ = baseRoot.Close() }()

	return scanSkillDirEntriesWithRoot(baseRoot, absBase, scope, sourceRepoID)
}

func scanSkillDirEntriesWithRoot(baseRoot *os.Root, absBase, scope, sourceRepoID string) ([]contracts.SkillRecord, error) {
	dirFile, err := baseRoot.Open(".")
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("open skills dir %q: %w", absBase, err)
	}
	entries, err := dirFile.ReadDir(-1)
	_ = dirFile.Close()
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("read skills dir %q: %w", absBase, err)
	}

	// 按目录名排序保证同一源目录内扫描结果确定。
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Name() < entries[j].Name()
	})

	records := make([]contracts.SkillRecord, 0, len(entries))
	for _, entry := range entries {
		dirName := entry.Name()
		if err := ValidateSkillName(dirName); err != nil {
			continue
		}
		// 经由 baseRoot.OpenRoot(dirName) 打开子技能目录，内核级阻断指向 baseDir 外部的目录符号链接逃逸。
		skillRoot, rootErr := baseRoot.OpenRoot(dirName)
		if rootErr != nil {
			continue
		}
		content, _, readErr := readSkillFileBounded(skillRoot, skillDocFilename, contracts.MaxSkillReadBytes)
		if readErr != nil {
			_ = skillRoot.Close()
			continue
		}
		refs := listReferencesInRoot(skillRoot)
		_ = skillRoot.Close()

		parsedName, desc := parseSkillMarkdown(content)
		finalName := parsedName
		if finalName == "" {
			finalName = dirName
		}
		if err := ValidateSkillName(finalName); err != nil {
			// Frontmatter 中显式声明非法名称（如含 ../）时跳过该技能，防止路径穿越。
			continue
		}

		skillDir := filepath.Join(absBase, dirName)
		records = append(records, contracts.SkillRecord{
			Name:             finalName,
			Description:      desc,
			Scope:            scope,
			OriginPath:       filepath.Join(skillDir, skillDocFilename),
			SkillDir:         skillDir,
			SourceSkillsRoot: absBase,
			Enabled:          true,
			HasReferences:    len(refs) > 0,
			SourceRepoID:     sourceRepoID,
		})
	}
	return records, nil
}
