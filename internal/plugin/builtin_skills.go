package plugin

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/plugin/importer"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 内置插件嵌入式 Skill 提取与安全物化
// ==============================

const (
	builtinSkillsCacheDirName = ".builtin-skills"
	builtinSkillDocFilename   = "SKILL.md"
	maxBuiltinSkillFiles      = 256
	maxBuiltinSkillTotalBytes = 4 * 1024 * 1024
	maxBuiltinSkillDepth      = 4
	maxBuiltinSkillDescRunes  = 200
)

type embeddedSkillFile struct {
	relPath string // 相对插件资产根的 POSIX 路径（如 "skills/verdor-github-help/SKILL.md"）
	data    []byte
}

// extractEmbeddedSkillComponents 扫描内置插件嵌入式 assetsFS 中的 relDirs，
// 提取单层 `<relDir>/<skillDir>/SKILL.md` 组件元数据供 PluginInfo.BundleComponents 展示与在线预览。
func extractEmbeddedSkillComponents(assetsFS fs.FS, relDirs []string) []importer.BundleComponent {
	if assetsFS == nil || len(relDirs) == 0 {
		return nil
	}
	var out []importer.BundleComponent
	seen := make(map[string]struct{})
	for _, rawDir := range relDirs {
		cleanDir, ok := normalizeEmbeddedRelDir(rawDir)
		if !ok {
			continue
		}
		entries, err := fs.ReadDir(assetsFS, cleanDir)
		if err != nil {
			continue
		}
		for _, ent := range entries {
			dirName := ent.Name()
			if !ent.IsDir() || strings.HasPrefix(dirName, ".") || dirName == ".." {
				continue
			}
			docRel := path.Join(cleanDir, dirName, builtinSkillDocFilename)
			st, stErr := fs.Stat(assetsFS, docRel)
			if stErr != nil || !st.Mode().IsRegular() {
				continue
			}
			if _, dup := seen[docRel]; dup {
				continue
			}
			seen[docRel] = struct{}{}

			raw, readErr := readEmbeddedSkillFileBounded(assetsFS, docRel, maxPluginBundleFileBytes)
			if readErr != nil {
				continue
			}
			parsedName, parsedDesc := parseEmbeddedSkillFrontmatter(string(raw))
			skillName := strings.TrimSpace(parsedName)
			if skillName == "" {
				skillName = dirName
			}
			out = append(out, importer.BundleComponent{
				Kind:        "skill",
				Name:        skillName,
				Description: parsedDesc,
				RelPath:     docRel,
				SupportMode: "native",
			})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].RelPath < out[j].RelPath
	})
	return out
}

// materializeBuiltinSkillDir 将内置插件嵌入式 assetsFS 中的只读 Skill 目录按内容指纹幂等物化至
// `<dataDir>/.builtin-skills/<fingerprint[:16]>/<relDir>`，供 SkillRegistry 的 os.OpenRoot 扫描与通道 A 软链投射复用。
//
// 安全与卫生边界：
//   - 若 assetsFS 中不存在 relDir 或不含任何 `<skill>/SKILL.md`，零磁盘 IO 直接返回 ("", nil)；
//   - 沿途逐级 Lstat 拒绝符号链接，物化目录权限严格 `0700`、文件权限严格 `0600`；
//   - 通过包含 SKILL.md 实际字节的联合 SHA-256 指纹做幂等标记，命中时零写盘返回，变更时原子切换并清理旧版本目录。
func (b *Broker) materializeBuiltinSkillDir(dp *discoveredPlugin, relDir string) (string, error) {
	if dp == nil || dp.assetsFS == nil || dp.manifest == nil {
		return "", nil
	}
	cleanRelDir, ok := normalizeEmbeddedRelDir(relDir)
	if !ok {
		return "", nil
	}
	files, hasSkill, err := collectEmbeddedSkillFiles(dp.assetsFS, cleanRelDir)
	if err != nil || !hasSkill {
		return "", err
	}

	dataDir := strings.TrimSpace(dp.dataDir)
	if dataDir == "" {
		dataDir = b.resolveDataDir(dp.manifest.ID)
	}
	if dataDir == "" {
		return "", errors.New("builtin plugin dataDir is empty")
	}

	fingerprint := computeEmbeddedSkillFingerprint(dp.manifestHash, cleanRelDir, files)
	relPrefix := shortRelDirPrefix(cleanRelDir)
	tag := relPrefix + "-" + fingerprint[:16]
	baseCacheDir := filepath.Join(dataDir, builtinSkillsCacheDirName)
	versionDir := filepath.Join(baseCacheDir, tag)
	targetDir := filepath.Join(versionDir, filepath.FromSlash(cleanRelDir))
	readyFile := filepath.Join(versionDir, ".ready")

	b.builtinSkillsMu.Lock()
	defer b.builtinSkillsMu.Unlock()

	if isMaterializedBuiltinSkillReady(dataDir, baseCacheDir, versionDir, targetDir, readyFile, fingerprint) {
		return targetDir, nil
	}

	if err := ensureSafePrivateDir(dataDir); err != nil {
		return "", err
	}
	if err := ensureSafePrivateDir(baseCacheDir); err != nil {
		return "", err
	}

	stagingDir, err := os.MkdirTemp(baseCacheDir, ".staging-"+tag+"-*")
	if err != nil {
		return "", fmt.Errorf("create builtin skill staging dir: %w", err)
	}
	cleanupStaging := true
	defer func() {
		if cleanupStaging {
			_ = os.RemoveAll(stagingDir)
		}
	}()
	if err := os.Chmod(stagingDir, 0o700); err != nil {
		return "", fmt.Errorf("chmod builtin skill staging dir: %w", err)
	}

	for _, f := range files {
		destPath := filepath.Join(stagingDir, filepath.FromSlash(f.relPath))
		if err := os.MkdirAll(filepath.Dir(destPath), 0o700); err != nil {
			return "", fmt.Errorf("mkdir builtin skill parent: %w", err)
		}
		if err := os.WriteFile(destPath, f.data, 0o600); err != nil {
			return "", fmt.Errorf("write builtin skill file %q: %w", f.relPath, err)
		}
	}
	if err := os.WriteFile(filepath.Join(stagingDir, ".ready"), []byte(fingerprint+"\n"), 0o600); err != nil {
		return "", fmt.Errorf("write builtin skill marker: %w", err)
	}

	if st, lerr := os.Lstat(versionDir); lerr == nil {
		if st.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("builtin skill cache path %q cannot be a symlink", versionDir)
		}
		if err := os.RemoveAll(versionDir); err != nil {
			return "", fmt.Errorf("remove stale builtin skill version dir: %w", err)
		}
	}
	if err := os.Rename(stagingDir, versionDir); err != nil {
		return "", fmt.Errorf("commit builtin skill cache dir: %w", err)
	}
	cleanupStaging = false

	pruneStaleBuiltinSkillVersions(baseCacheDir, relPrefix+"-", tag)
	return targetDir, nil
}

// ==============================
// 私有嵌入式扫描、指纹与权限校验辅助
// ==============================

func normalizeEmbeddedRelDir(raw string) (string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.ContainsRune(trimmed, 0) || strings.Contains(trimmed, `\`) {
		return "", false
	}
	for _, seg := range strings.Split(trimmed, "/") {
		if seg == ".." {
			return "", false
		}
	}
	cleaned := strings.TrimPrefix(path.Clean("/"+trimmed), "/")
	if cleaned == "" || cleaned == "." || strings.HasPrefix(cleaned, "..") {
		return "", false
	}
	return cleaned, true
}

func collectEmbeddedSkillFiles(assetsFS fs.FS, cleanRelDir string) ([]embeddedSkillFile, bool, error) {
	info, err := fs.Stat(assetsFS, cleanRelDir)
	if err != nil || !info.IsDir() {
		return nil, false, nil
	}

	baseDepth := strings.Count(cleanRelDir, "/")
	var (
		files      []embeddedSkillFile
		totalBytes int64
		hasSkill   bool
	)
	walkErr := fs.WalkDir(assetsFS, cleanRelDir, func(p string, d fs.DirEntry, wErr error) error {
		if wErr != nil {
			return wErr
		}
		if p == cleanRelDir {
			return nil
		}
		relFromBase := strings.TrimPrefix(p, cleanRelDir+"/")
		depth := strings.Count(p, "/") - baseDepth
		if depth > maxBuiltinSkillDepth {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		name := d.Name()
		if strings.HasPrefix(name, ".") || name == ".." {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			return nil
		}
		if len(files) >= maxBuiltinSkillFiles {
			return fmt.Errorf("embedded skill dir %q exceeds file count limit %d", cleanRelDir, maxBuiltinSkillFiles)
		}
		data, rErr := readEmbeddedSkillFileBounded(assetsFS, p, maxPluginBundleFileBytes)
		if rErr != nil {
			return rErr
		}
		totalBytes += int64(len(data))
		if totalBytes > maxBuiltinSkillTotalBytes {
			return fmt.Errorf("embedded skill dir %q exceeds total size limit", cleanRelDir)
		}
		// 判定是否存在标准单层 `<skillDir>/SKILL.md` 结构。
		if segs := strings.Split(relFromBase, "/"); len(segs) == 2 && segs[1] == builtinSkillDocFilename {
			hasSkill = true
		}
		files = append(files, embeddedSkillFile{relPath: p, data: data})
		return nil
	})
	if walkErr != nil {
		return nil, false, walkErr
	}
	sort.Slice(files, func(i, j int) bool {
		return files[i].relPath < files[j].relPath
	})
	return files, hasSkill, nil
}

func readEmbeddedSkillFileBounded(assetsFS fs.FS, relPath string, maxBytes int64) ([]byte, error) {
	f, err := assetsFS.Open(relPath)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

	data, exceeded, err := utility.ReadLimited(f, maxBytes)
	if err != nil {
		return nil, err
	}
	if exceeded {
		return nil, fmt.Errorf("embedded skill file %q exceeds %d bytes", relPath, maxBytes)
	}
	return data, nil
}

func computeEmbeddedSkillFingerprint(manifestHash, cleanRelDir string, files []embeddedSkillFile) string {
	h := sha256.New()
	h.Write([]byte(strings.TrimSpace(manifestHash)))
	h.Write([]byte{0})
	h.Write([]byte(cleanRelDir))
	h.Write([]byte{0})
	for _, f := range files {
		h.Write([]byte(f.relPath))
		h.Write([]byte{0})
		h.Write(f.data)
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

func ensureSafePrivateDir(dir string) error {
	if st, err := os.Lstat(dir); err == nil {
		if st.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("directory %q cannot be a symlink", dir)
		}
		if !st.IsDir() {
			return fmt.Errorf("path %q is not a directory", dir)
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return os.MkdirAll(dir, 0o700)
}

func isMaterializedBuiltinSkillReady(dataDir, baseCacheDir, versionDir, targetDir, readyFile, expectedFingerprint string) bool {
	for _, d := range []string{dataDir, baseCacheDir, versionDir, targetDir} {
		st, err := os.Lstat(d)
		if err != nil || st.Mode()&os.ModeSymlink != 0 || !st.IsDir() {
			return false
		}
	}
	st, err := os.Lstat(readyFile)
	if err != nil || st.Mode()&os.ModeSymlink != 0 || !st.Mode().IsRegular() {
		return false
	}
	raw, err := os.ReadFile(readyFile)
	if err != nil {
		return false
	}
	return strings.TrimSpace(string(raw)) == expectedFingerprint
}

func shortRelDirPrefix(cleanRelDir string) string {
	sum := sha256.Sum256([]byte(cleanRelDir))
	return hex.EncodeToString(sum[:4])
}

func pruneStaleBuiltinSkillVersions(baseCacheDir, relPrefix, keepTag string) {
	entries, err := os.ReadDir(baseCacheDir)
	if err != nil {
		return
	}
	for _, ent := range entries {
		name := ent.Name()
		if !strings.HasPrefix(name, relPrefix) || name == keepTag || strings.HasPrefix(name, ".staging-") {
			continue
		}
		full := filepath.Join(baseCacheDir, name)
		if st, lerr := os.Lstat(full); lerr == nil && st.Mode()&os.ModeSymlink == 0 {
			_ = os.RemoveAll(full)
		}
	}
}

func parseEmbeddedSkillFrontmatter(content string) (name, description string) {
	norm := strings.ReplaceAll(strings.TrimPrefix(content, "\uFEFF"), "\r\n", "\n")
	lines := strings.Split(norm, "\n")
	bodyStart := 0
	if len(lines) > 0 && strings.TrimSpace(lines[0]) == "---" {
		endIdx := -1
		for i := 1; i < len(lines); i++ {
			t := strings.TrimSpace(lines[i])
			if t == "---" || t == "..." {
				endIdx = i
				break
			}
		}
		if endIdx > 0 {
			name, description = parseSimpleFrontmatterNameDesc(lines[1:endIdx])
			bodyStart = endIdx + 1
		}
	}
	name = strings.TrimSpace(name)
	description = compactEmbeddedSkillDesc(description)
	if description == "" {
		for _, line := range lines[bodyStart:] {
			t := strings.TrimSpace(line)
			if t == "" || strings.HasPrefix(t, "#") || strings.HasPrefix(t, ">") {
				continue
			}
			description = compactEmbeddedSkillDesc(t)
			break
		}
	}
	return name, description
}

func parseSimpleFrontmatterNameDesc(lines []string) (name, description string) {
	var (
		blockKey   string
		blockLines []string
	)
	flush := func() {
		if blockKey == "" {
			return
		}
		joined := strings.TrimSpace(strings.Join(blockLines, " "))
		if blockKey == "name" {
			name = joined
		} else if blockKey == "description" {
			description = joined
		}
		blockKey = ""
		blockLines = nil
	}
	for _, raw := range lines {
		trimmed := strings.TrimSpace(raw)
		if blockKey != "" {
			if trimmed == "" {
				continue
			}
			if strings.HasPrefix(raw, " ") || strings.HasPrefix(raw, "\t") {
				blockLines = append(blockLines, trimmed)
				continue
			}
			flush()
		}
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		colonIdx := strings.IndexByte(raw, ':')
		if colonIdx <= 0 {
			continue
		}
		key := strings.ToLower(strings.TrimSpace(raw[:colonIdx]))
		if key != "name" && key != "description" {
			continue
		}
		val := strings.TrimSpace(raw[colonIdx+1:])
		if val == "|" || val == ">" || val == "|-" || val == ">-" || val == "|+" || val == ">+" {
			blockKey = key
			blockLines = nil
			continue
		}
		val = strings.Trim(val, `"'`)
		if key == "name" {
			name = strings.TrimSpace(val)
		} else {
			description = strings.TrimSpace(val)
		}
	}
	flush()
	return name, description
}

func compactEmbeddedSkillDesc(raw string) string {
	joined := strings.Join(strings.Fields(raw), " ")
	if utf8.RuneCountInString(joined) <= maxBuiltinSkillDescRunes {
		return joined
	}
	return utility.RunePrefix(joined, maxBuiltinSkillDescRunes-1) + "…"
}
