package skills

import (
	"crypto/sha256"
	"encoding/hex"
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
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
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
	if utf8.RuneCountInString(joined) > maxDescriptionRunes {
		prefix := utility.RunePrefix(joined, maxDescriptionRunes-1)
		// 维持原先逐码点写入的语义：被截断的非法字节逐个转为替换字符。
		if !utf8.ValidString(prefix) {
			prefix = string([]rune(prefix))
		}
		return prefix + "…"
	}
	return joined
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

// readSkillFileBounded 使用已打开的 os.Root 在单次硬上限内安全读取目标相对路径文件，拒绝符号链接。
func readSkillFileBounded(root *os.Root, relPath string, maxBytes int64) (content string, truncated bool, err error) {
	content, truncated, _, err = readSkillFileWithHash(root, relPath, maxBytes)
	return content, truncated, err
}

const maxSkillHashDrainBytes = 4 * 1024 * 1024

// readSkillFileWithHash 在 os.Root 沙箱内拒绝符号链接与非常规文件，读取有界文本并计算完整 SHA-256 指纹。
func readSkillFileWithHash(root *os.Root, relPath string, maxBytes int64) (content string, truncated bool, sha256Hex string, err error) {
	linfo, err := root.Lstat(relPath)
	if err != nil {
		return "", false, "", err
	}
	if linfo.Mode()&os.ModeSymlink != 0 {
		return "", false, "", fmt.Errorf("%w: target %q cannot be a symlink", contracts.ErrPreconditionFailed, relPath)
	}
	if linfo.IsDir() {
		return "", false, "", fmt.Errorf("%w: target %q is a directory", contracts.ErrInvalidArgument, relPath)
	}
	if !linfo.Mode().IsRegular() {
		return "", false, "", fmt.Errorf("%w: target %q is not a regular file", contracts.ErrPreconditionFailed, relPath)
	}

	f, err := root.Open(relPath)
	if err != nil {
		return "", false, "", err
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return "", false, "", err
	}
	if info.IsDir() {
		return "", false, "", fmt.Errorf("%w: target %q is a directory", contracts.ErrInvalidArgument, relPath)
	}
	if !info.Mode().IsRegular() || !os.SameFile(linfo, info) {
		return "", false, "", fmt.Errorf("%w: target %q changed during open", contracts.ErrPreconditionFailed, relPath)
	}

	h := sha256.New()
	raw, truncated, err := utility.ReadLimited(io.TeeReader(f, h), maxBytes)
	if err != nil {
		return "", false, "", err
	}
	if truncated {
		_, _ = io.Copy(h, io.LimitReader(f, maxSkillHashDrainBytes))
		raw = trimUTF8Boundary(raw)
	}
	return string(raw), truncated, hex.EncodeToString(h.Sum(nil)), nil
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
	if filepath.IsAbs(trimmed) || strings.HasPrefix(trimmed, "/") || strings.HasPrefix(trimmed, `\`) || utility.IsWindowsDrivePath(trimmed) {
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
	return scanSkillDirEntriesWithOrigin(baseDir, scope, sourceRepoID, contracts.OriginEcosystemVerdor, contracts.OriginScopeGlobal, false)
}

func scanSkillDirEntriesWithOrigin(
	baseDir, scope, sourceRepoID, originEcosystem, originScope string,
	readonlyExternal bool,
) ([]contracts.SkillRecord, error) {
	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		absBase = filepath.Clean(baseDir)
	}
	exists, isDir, isLink, inspectErr := inspectDirNoLink(absBase)
	if inspectErr != nil {
		return nil, fmt.Errorf("stat skills dir %q: %w", baseDir, inspectErr)
	}
	if !exists || isLink || !isDir {
		return nil, nil
	}

	baseRoot, err := os.OpenRoot(absBase)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("open skills root %q: %w", absBase, err)
	}
	defer func() { _ = baseRoot.Close() }()

	return scanSkillDirEntriesWithRootMeta(baseRoot, absBase, scope, sourceRepoID, originEcosystem, originScope, readonlyExternal)
}

func scanSkillDirEntriesWithRoot(baseRoot *os.Root, absBase, scope, sourceRepoID string) ([]contracts.SkillRecord, error) {
	return scanSkillDirEntriesWithRootMeta(baseRoot, absBase, scope, sourceRepoID, contracts.OriginEcosystemVerdor, contracts.OriginScopeWorkspace, false)
}

func scanSkillDirEntriesWithRootMeta(
	baseRoot *os.Root,
	absBase, scope, sourceRepoID, originEcosystem, originScope string,
	readonlyExternal bool,
) ([]contracts.SkillRecord, error) {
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
		if strings.HasPrefix(dirName, ".") {
			continue
		}
		// 严格拒绝符号链接与重解析点子目录，阻断目录逃逸。
		linfo, lerr := baseRoot.Lstat(dirName)
		if lerr != nil || linfo.Mode()&os.ModeSymlink != 0 || !linfo.IsDir() {
			continue
		}
		skillDir := filepath.Join(absBase, dirName)
		if exists, isDir, isLink, iErr := inspectDirNoLink(skillDir); iErr != nil || !exists || !isDir || isLink {
			continue
		}
		// 经由 baseRoot.OpenRoot(dirName) 打开子技能目录，内核级阻断指向 baseDir 外部的目录符号链接逃逸。
		skillRoot, rootErr := baseRoot.OpenRoot(dirName)
		if rootErr != nil {
			continue
		}
		rec, ok := buildSkillRecordFromRoot(skillRoot, skillDir, absBase, dirName, scope, sourceRepoID, originEcosystem, originScope, readonlyExternal)
		_ = skillRoot.Close()
		if !ok {
			continue
		}
		records = append(records, rec)
	}
	return records, nil
}

// buildSkillRecordFromRoot 在已打开的 skillRoot 内安全读取非软链 SKILL.md（永不执行 scripts/）并组装 SkillRecord。
func buildSkillRecordFromRoot(
	skillRoot *os.Root,
	skillDir, sourceSkillsRoot, dirName, scope, sourceRepoID, originEcosystem, originScope string,
	readonlyExternal bool,
) (contracts.SkillRecord, bool) {
	content, _, shaHex, readErr := readSkillFileWithHash(skillRoot, skillDocFilename, contracts.MaxSkillReadBytes)
	if readErr != nil {
		return contracts.SkillRecord{}, false
	}
	refs := listReferencesInRoot(skillRoot)

	parsedName, desc := parseSkillMarkdown(content)
	finalName := parsedName
	if finalName == "" {
		finalName = dirName
	}
	if err := ValidateSkillName(finalName); err != nil {
		// Frontmatter 中显式声明非法名称（如含 ../）时跳过该技能，防止路径穿越。
		return contracts.SkillRecord{}, false
	}

	eco := strings.TrimSpace(originEcosystem)
	if eco == "" {
		eco = contracts.OriginEcosystemVerdor
	}
	orgScope := strings.TrimSpace(originScope)
	if orgScope == "" {
		orgScope = contracts.OriginScopeGlobal
	}

	return contracts.SkillRecord{
		Name:                   finalName,
		Description:            desc,
		Scope:                  scope,
		OriginPath:             filepath.Join(skillDir, skillDocFilename),
		SkillDir:               skillDir,
		SourceSkillsRoot:       sourceSkillsRoot,
		Enabled:                true,
		HasReferences:          len(refs) > 0,
		SourceRepoID:           sourceRepoID,
		OriginEcosystem:        eco,
		OriginScope:            orgScope,
		ReadonlyExternal:       readonlyExternal,
		DiscoveryApprovalState: contracts.DiscoveryApprovalActive,
		SourceSHA256:           shaHex,
	}, true
}

// openTrustedSubdirRoot 从可信锚点根逐层校验 relSegs 均非软链/重解析点并以 os.OpenRoot 打开最终子目录。
func openTrustedSubdirRoot(anchorRoot *os.Root, absAnchor string, relSegs ...string) (*os.Root, string, bool) {
	if anchorRoot == nil || len(relSegs) == 0 {
		return nil, "", false
	}
	var (
		curRoot   = anchorRoot
		ownsRoot  = false
		curPath   = absAnchor
	)
	for _, seg := range relSegs {
		linfo, err := curRoot.Lstat(seg)
		if err != nil || linfo.Mode()&os.ModeSymlink != 0 || !linfo.IsDir() {
			if ownsRoot {
				_ = curRoot.Close()
			}
			return nil, "", false
		}
		nextPath := filepath.Join(curPath, seg)
		if exists, isDir, isLink, iErr := inspectDirNoLink(nextPath); iErr != nil || !exists || !isDir || isLink {
			if ownsRoot {
				_ = curRoot.Close()
			}
			return nil, "", false
		}
		nextRoot, err := curRoot.OpenRoot(seg)
		if ownsRoot {
			_ = curRoot.Close()
		}
		if err != nil {
			return nil, "", false
		}
		curRoot = nextRoot
		ownsRoot = true
		curPath = nextPath
	}
	return curRoot, curPath, true
}
