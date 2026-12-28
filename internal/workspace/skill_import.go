package workspace

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 技能扫描与导入安全常量
// ==============================

const (
	skillDocFileName            = "SKILL.md"
	skillReferencesSubdir       = "references"
	skillAssetsSubdir           = "assets"
	maxSkillImportFileBytes     = int64(contracts.MaxSkillReadBytes) // 256 KiB 单文件硬上限
	maxSkillImportTotalBytes    = int64(4 * 1024 * 1024)             // 4 MiB 单技能累计复制上限
	maxSkillImportFiles         = 256                                // 单技能最多复制的常规文件数
	maxSkillImportDepth         = 8                                  // references/ 与 assets/ 最大递归深度
	maxSkillDescriptionRunes    = 300                                // 摘要最大单行字符数
	defaultSkillGitCloneTimeout = 60 * time.Second                   // Git 浅克隆超时时间
)

var skillSlugRegex = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)

// ==============================
// 导出本机技能扫描与安全导入入口
// ==============================

// ScanLocalSkills 只读扫描本机 `~/.agents/skills`、`~/.claude/skills`、`~/.codex/skills`
// 以及可选 `<workspace>/.agents/skills`、`<workspace>/.claude/skills`、`<workspace>/.codex/skills` 中的合法 SKILL.md 技能目录。
//
// 严格遵循 incidents/0007 与 incidents/0013 防线：
// 逐层 Lstat 拒绝符号链接与 Windows Reparse Point，使用 os.OpenRoot 限制访问边界，
// 校验 SKILL.md 为不超过 256 KiB 的合法 UTF-8 常规文件，按 slug 确定性去重并标注是否已托管。
func (m *Manager) ScanLocalSkills(ctx context.Context, workspaceRoot string) ([]*corev1.LocalSkillCandidate, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	var validWSRoot string
	if strings.TrimSpace(workspaceRoot) != "" {
		resolved, err := m.ValidateRoot(ctx, workspaceRoot)
		if err != nil {
			return nil, err
		}
		validWSRoot = resolved
	}

	homeDir, _ := m.resolveHomeDir()

	type scanSource struct {
		origin    string
		baseRoot  string // 可信锚点根（homeDir 或 validWSRoot）
		relSegs   []string
		isManaged bool
	}

	var sources []scanSource
	if homeDir != "" {
		sources = append(sources, scanSource{
			origin:    "agents",
			baseRoot:  homeDir,
			relSegs:   []string{".agents", "skills"},
			isManaged: true,
		})
	}
	if validWSRoot != "" {
		sources = append(sources,
			scanSource{
				origin:    "workspace",
				baseRoot:  validWSRoot,
				relSegs:   []string{".agents", "skills"},
				isManaged: true,
			},
			scanSource{
				origin:    "claude",
				baseRoot:  validWSRoot,
				relSegs:   []string{".claude", "skills"},
				isManaged: false,
			},
			scanSource{
				origin:    "codex",
				baseRoot:  validWSRoot,
				relSegs:   []string{".codex", "skills"},
				isManaged: false,
			},
		)
	}
	if homeDir != "" {
		sources = append(sources,
			scanSource{
				origin:    "claude",
				baseRoot:  homeDir,
				relSegs:   []string{".claude", "skills"},
				isManaged: false,
			},
			scanSource{
				origin:    "codex",
				baseRoot:  homeDir,
				relSegs:   []string{".codex", "skills"},
				isManaged: false,
			},
		)
	}

	managedSlugs := make(map[string]bool)
	seenSlugs := make(map[string]bool)
	seenPaths := make(map[string]bool)
	candidates := make([]*corev1.LocalSkillCandidate, 0, 16)

	for _, src := range sources {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		found := scanLocalSkillSourceDir(ctx, src.baseRoot, src.relSegs, src.origin)
		for _, item := range found {
			if src.isManaged {
				managedSlugs[item.Slug] = true
			}
			canonPath := filepath.Clean(item.SourcePath)
			if seenPaths[canonPath] || seenSlugs[item.Slug] {
				continue
			}
			seenPaths[canonPath] = true
			seenSlugs[item.Slug] = true
			item.AlreadyManaged = src.isManaged || managedSlugs[item.Slug]
			candidates = append(candidates, item)
		}
	}

	// 二次刷新 already_managed，确保任意顺序发现的外部候选在已存在托管同名 slug 时准确标真。
	for _, c := range candidates {
		if managedSlugs[c.Slug] {
			c.AlreadyManaged = true
		}
	}

	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].Slug != candidates[j].Slug {
			return candidates[i].Slug < candidates[j].Slug
		}
		return candidates[i].SourceOrigin < candidates[j].SourceOrigin
	})
	return candidates, nil
}

// ImportSkill 将本地目录（`source_kind="local"`）或 Git 仓库（`source_kind="git"`）中的合法技能
// 安全导入至全局（`~/.agents/skills/<slug>`）或工作区（`<workspace>/.agents/skills/<slug>`）托管目录。
//
// 安全与原子性保证（incidents/0007 · incidents/0013）：
//   - 仅复制 `SKILL.md` 及可选同级 `references/`、`assets/`，跳过 `.git`，绝不执行任何脚本；
//   - 全程经 `os.OpenRoot` 与 `Lstat` 阻断符号链接与 Windows Reparse Point 逃逸；
//   - 校验 `SKILL.md` 为合法 UTF-8 且所有文件均 `<= 256 KiB`；
//   - 目标已存在且 `overwrite=false` 时返回 [contracts.ErrAlreadyExists]；
//   - 采用同级目录 staging + 原子重命名落盘（覆盖时带失败回滚保护）。
func (m *Manager) ImportSkill(ctx context.Context, req *corev1.ImportSkillRequest) (*corev1.ImportSkillResponse, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if req == nil {
		return nil, fmt.Errorf("%w: import skill request is required", contracts.ErrInvalidArgument)
	}

	sourceKind := strings.ToLower(strings.TrimSpace(req.GetSourceKind()))
	if sourceKind != "local" && sourceKind != "git" {
		return nil, fmt.Errorf("%w: unsupported source_kind %q (expected \"local\" or \"git\")", contracts.ErrInvalidArgument, req.GetSourceKind())
	}

	sourceURI := strings.TrimSpace(req.GetSourceUri())
	if sourceURI == "" {
		return nil, fmt.Errorf("%w: source_uri is required", contracts.ErrInvalidArgument)
	}

	targetScope := strings.ToLower(strings.TrimSpace(req.GetTargetScope()))
	if targetScope != "global" && targetScope != "workspace" {
		return nil, fmt.Errorf("%w: unsupported target_scope %q (expected \"global\" or \"workspace\")", contracts.ErrInvalidArgument, req.GetTargetScope())
	}

	slug, err := resolveImportSlug(req.GetSlug(), sourceKind, sourceURI)
	if err != nil {
		return nil, err
	}

	// 1. 解析并逐层防软链验证目标 skills 根目录。
	var (
		skillsBaseDir string
		skillScope    string
	)
	if targetScope == "global" {
		homeDir, hErr := m.resolveHomeDir()
		if hErr != nil || homeDir == "" {
			return nil, fmt.Errorf("resolve user home directory: %w", hErr)
		}
		skillsBaseDir, err = ensureSafeSkillsBaseDir(homeDir, ".agents", "skills")
		if err != nil {
			return nil, err
		}
		skillScope = contracts.SkillScopeUser
	} else {
		wsRootRaw := strings.TrimSpace(req.GetWorkspaceRoot())
		if wsRootRaw == "" {
			return nil, fmt.Errorf("%w: workspace_root is required for workspace scope", contracts.ErrInvalidArgument)
		}
		validWSRoot, vErr := m.ValidateRoot(ctx, wsRootRaw)
		if vErr != nil {
			return nil, vErr
		}
		skillsBaseDir, err = ensureSafeWorkspaceSkillsBaseDir(validWSRoot)
		if err != nil {
			return nil, err
		}
		skillScope = contracts.SkillScopeProject
	}

	// 2. 准备源技能目录（local 直接验真；git 浅克隆至临时目录并在退出时无条件清理）。
	var (
		srcSkillDir string
		cleanupSrc  func()
	)
	switch sourceKind {
	case "local":
		srcSkillDir, err = m.resolveLocalSkillSourceDir(sourceURI)
		if err != nil {
			return nil, err
		}
	case "git":
		if err := validateSkillGitURI(sourceURI); err != nil {
			return nil, err
		}
		srcSkillDir, cleanupSrc, err = cloneSkillGitSourceWithProxy(ctx, sourceURI, slug, m.networkProxy())
		if err != nil {
			return nil, err
		}
		defer cleanupSrc()
	}

	// 3. 在目标技能路径上串行加锁，检查是否存在冲突或目标被替换为软链。
	destDir := filepath.Join(skillsBaseDir, slug)
	unlock := m.fileWrites.lock(destDir)
	defer unlock()

	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	existed := false
	if st, statErr := os.Lstat(destDir); statErr == nil {
		if isSymlinkOrReparsePoint(destDir, st) {
			return nil, fmt.Errorf("%w: refusal to overwrite symlink/reparse point at %q", contracts.ErrPreconditionFailed, destDir)
		}
		if !req.GetOverwrite() {
			return nil, fmt.Errorf("%w: skill %q already exists at %s", contracts.ErrAlreadyExists, slug, destDir)
		}
		existed = true
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return nil, fmt.Errorf("stat destination skill dir %q: %w", destDir, statErr)
	}

	// 4. 在目标同目录创建 staging 临时目录，安全校验并复制 SKILL.md + references/ + assets/。
	stageDir, err := os.MkdirTemp(skillsBaseDir, ".tmp-skill-import-"+slug+"-*")
	if err != nil {
		return nil, fmt.Errorf("create skill import staging dir: %w", err)
	}
	stageCleanup := true
	defer func() {
		if stageCleanup {
			_ = os.RemoveAll(stageDir)
		}
	}()
	hardenSkillDir(stageDir)

	copied, err := copyValidatedSkillDir(ctx, srcSkillDir, stageDir, slug)
	if err != nil {
		return nil, err
	}

	// 5. 原子落盘切换（覆盖时先迁出旧目录至同级备份，若新目录重命名失败则回滚旧目录）。
	overwritten := false
	if !existed {
		if err := os.Rename(stageDir, destDir); err != nil {
			return nil, fmt.Errorf("commit imported skill %q: %w", slug, err)
		}
		stageCleanup = false
	} else {
		backupDir := filepath.Join(skillsBaseDir, fmt.Sprintf(".tmp-skill-backup-%s-%s", slug, utility.TempHexSuffix(6)))
		if err := os.Rename(destDir, backupDir); err != nil {
			return nil, fmt.Errorf("backup existing skill %q before overwrite: %w", slug, err)
		}
		if err := os.Rename(stageDir, destDir); err != nil {
			_ = os.Rename(backupDir, destDir)
			return nil, fmt.Errorf("replace existing skill %q: %w", slug, err)
		}
		stageCleanup = false
		overwritten = true
		_ = os.RemoveAll(backupDir)
	}
	hardenSkillDir(destDir)
	invalidateSkillsDirCache(skillsBaseDir)

	return &corev1.ImportSkillResponse{
		Skill: &corev1.SkillInfo{
			Name:          copied.displayName,
			Description:   copied.description,
			Scope:         skillScope,
			Path:          filepath.Join(destDir, skillDocFileName),
			Enabled:       true,
			HasReferences: copied.hasReferences,
		},
		InstalledPath: destDir,
		Overwritten:   overwritten,
	}, nil
}

// ==============================
// 私有扫描、校验、Git 拉取与安全复制辅助
// ==============================

func (m *Manager) resolveHomeDir() (string, error) {
	if m != nil && strings.TrimSpace(m.homeDir) != "" {
		return filepath.Clean(strings.TrimSpace(m.homeDir)), nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Clean(home), nil
}

func scanLocalSkillSourceDir(ctx context.Context, anchorRoot string, relSegs []string, origin string) []*corev1.LocalSkillCandidate {
	baseRoot, skillsDir, ok := openTrustedSkillsDirReadOnly(anchorRoot, relSegs)
	if !ok {
		return nil
	}
	defer func() { _ = baseRoot.Close() }()

	dirFile, err := baseRoot.Open(".")
	if err != nil {
		return nil
	}
	entries, err := dirFile.ReadDir(-1)
	_ = dirFile.Close()
	if err != nil {
		return nil
	}

	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Name() < entries[j].Name()
	})

	out := make([]*corev1.LocalSkillCandidate, 0, len(entries))
	for _, entry := range entries {
		if ctx != nil && ctx.Err() != nil {
			return out
		}
		dirName := entry.Name()
		if dirName == "" || dirName == "." || dirName == ".." || strings.HasPrefix(dirName, ".") {
			continue
		}

		skillDir := filepath.Join(skillsDir, dirName)
		info, lErr := os.Lstat(skillDir)
		if lErr != nil || isSymlinkOrReparsePoint(skillDir, info) || !info.IsDir() {
			continue
		}

		skillRoot, openErr := baseRoot.OpenRoot(dirName)
		if openErr != nil {
			continue
		}

		docContent, docErr := readValidatedSkillDoc(skillRoot, skillDir)
		if docErr != nil {
			_ = skillRoot.Close()
			continue
		}
		hasRefs := detectSafeReferencesSubdir(skillRoot, skillDir)
		_ = skillRoot.Close()

		slug := dirName
		if !skillSlugRegex.MatchString(slug) {
			slug = sanitizeDerivedSlug(dirName)
		}
		if slug == "" || !skillSlugRegex.MatchString(slug) {
			continue
		}

		parsedName, desc := parseSkillMarkdownContent(docContent)
		if parsedName == "" {
			parsedName = slug
		}

		out = append(out, &corev1.LocalSkillCandidate{
			Slug:          slug,
			Name:          parsedName,
			Description:   desc,
			SourcePath:    skillDir,
			SourceOrigin:  origin,
			HasReferences: hasRefs,
		})
	}
	return out
}

// openTrustedSkillsDirReadOnly 从可信锚点根逐层校验 relSegs 均非软链/重解析点并经 os.OpenRoot 打开最终目录。
func openTrustedSkillsDirReadOnly(anchorRoot string, relSegs []string) (*os.Root, string, bool) {
	if strings.TrimSpace(anchorRoot) == "" {
		return nil, "", false
	}
	cur := filepath.Clean(anchorRoot)
	root, err := os.OpenRoot(cur)
	if err != nil {
		return nil, "", false
	}
	for _, seg := range relSegs {
		nextPath := filepath.Join(cur, seg)
		info, lErr := os.Lstat(nextPath)
		if lErr != nil || isSymlinkOrReparsePoint(nextPath, info) || !info.IsDir() {
			_ = root.Close()
			return nil, "", false
		}
		nextRoot, oErr := root.OpenRoot(seg)
		_ = root.Close()
		if oErr != nil {
			return nil, "", false
		}
		root = nextRoot
		cur = nextPath
	}
	return root, cur, true
}

func readValidatedSkillDoc(skillRoot *os.Root, skillDir string) (string, error) {
	docPath := filepath.Join(skillDir, skillDocFileName)
	lInfo, err := os.Lstat(docPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("%w: %s not found in %q", contracts.ErrNotFound, skillDocFileName, skillDir)
		}
		return "", fmt.Errorf("lstat %s: %w", skillDocFileName, err)
	}
	if isSymlinkOrReparsePoint(docPath, lInfo) || !lInfo.Mode().IsRegular() {
		return "", fmt.Errorf("%w: %s must be a regular non-symlink file", contracts.ErrPreconditionFailed, skillDocFileName)
	}
	if lInfo.Size() > maxSkillImportFileBytes {
		return "", fmt.Errorf("%w: %s exceeds %d bytes limit", contracts.ErrInvalidArgument, skillDocFileName, maxSkillImportFileBytes)
	}

	rootInfo, err := skillRoot.Lstat(skillDocFileName)
	if err != nil {
		return "", fmt.Errorf("root lstat %s: %w", skillDocFileName, err)
	}
	if rootInfo.Mode()&os.ModeSymlink != 0 || !rootInfo.Mode().IsRegular() {
		return "", fmt.Errorf("%w: %s must be a regular non-symlink file", contracts.ErrPreconditionFailed, skillDocFileName)
	}

	f, err := skillRoot.Open(skillDocFileName)
	if err != nil {
		return "", fmt.Errorf("open %s: %w", skillDocFileName, err)
	}
	defer func() { _ = f.Close() }()

	raw, exceeded, err := utility.ReadLimited(f, maxSkillImportFileBytes)
	if err != nil {
		return "", fmt.Errorf("read %s: %w", skillDocFileName, err)
	}
	if exceeded {
		return "", fmt.Errorf("%w: %s exceeds %d bytes limit", contracts.ErrInvalidArgument, skillDocFileName, maxSkillImportFileBytes)
	}
	if !utf8.Valid(raw) || bytes.IndexByte(raw, 0) >= 0 {
		return "", fmt.Errorf("%w: %s must be valid UTF-8 text without NUL bytes", contracts.ErrInvalidArgument, skillDocFileName)
	}
	return string(raw), nil
}

func detectSafeReferencesSubdir(skillRoot *os.Root, skillDir string) bool {
	refPath := filepath.Join(skillDir, skillReferencesSubdir)
	lInfo, err := os.Lstat(refPath)
	if err != nil || isSymlinkOrReparsePoint(refPath, lInfo) || !lInfo.IsDir() {
		return false
	}
	rInfo, err := skillRoot.Lstat(skillReferencesSubdir)
	if err != nil || rInfo.Mode()&os.ModeSymlink != 0 || !rInfo.IsDir() {
		return false
	}
	return true
}

func resolveImportSlug(explicitSlug, sourceKind, sourceURI string) (string, error) {
	trimmed := strings.TrimSpace(explicitSlug)
	if trimmed != "" {
		if !skillSlugRegex.MatchString(trimmed) {
			return "", fmt.Errorf("%w: invalid skill slug %q (must match %s)", contracts.ErrInvalidArgument, explicitSlug, skillSlugRegex.String())
		}
		return trimmed, nil
	}

	var base string
	if sourceKind == "git" {
		base = extractGitRepoBaseName(sourceURI)
	} else {
		cleaned := filepath.Clean(strings.TrimSpace(sourceURI))
		base = filepath.Base(cleaned)
	}
	derived := sanitizeDerivedSlug(base)
	if derived == "" || !skillSlugRegex.MatchString(derived) {
		return "", fmt.Errorf("%w: cannot derive valid skill slug from %q; please provide slug explicitly", contracts.ErrInvalidArgument, sourceURI)
	}
	return derived, nil
}

func extractGitRepoBaseName(uri string) string {
	trimmed := strings.TrimRight(strings.TrimSpace(uri), "/")
	trimmed = strings.TrimSuffix(trimmed, ".git")
	if idx := strings.LastIndexAny(trimmed, "/:"); idx >= 0 && idx+1 < len(trimmed) {
		return trimmed[idx+1:]
	}
	return trimmed
}

func sanitizeDerivedSlug(raw string) string {
	lower := strings.ToLower(strings.TrimSpace(raw))
	var b strings.Builder
	prevSep := false
	for _, r := range lower {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9'):
			b.WriteRune(r)
			prevSep = false
		case r == '-' || r == '_':
			if b.Len() > 0 && !prevSep {
				b.WriteRune(r)
				prevSep = true
			}
		default:
			if b.Len() > 0 && !prevSep {
				b.WriteByte('-')
				prevSep = true
			}
		}
	}
	out := strings.Trim(b.String(), "-_")
	if len(out) > 64 {
		out = strings.TrimRight(out[:64], "-_")
	}
	return out
}

func (m *Manager) resolveLocalSkillSourceDir(sourceURI string) (string, error) {
	raw := strings.TrimSpace(sourceURI)
	if raw == "" {
		return "", fmt.Errorf("%w: local source_uri is required", contracts.ErrInvalidArgument)
	}
	if strings.ContainsRune(raw, 0) {
		return "", fmt.Errorf("%w: local source_uri contains NUL byte", contracts.ErrInvalidArgument)
	}
	if utility.HasParentSegment(raw) {
		return "", fmt.Errorf("%w: local source_uri %q must not contain parent traversal", contracts.ErrInvalidArgument, raw)
	}
	if raw == "~" || strings.HasPrefix(raw, "~/") || strings.HasPrefix(raw, `~\`) {
		homeDir, err := m.resolveHomeDir()
		if err != nil || homeDir == "" {
			return "", fmt.Errorf("%w: cannot expand home directory in %q", contracts.ErrInvalidArgument, raw)
		}
		if raw == "~" {
			raw = homeDir
		} else {
			raw = filepath.Join(homeDir, raw[2:])
		}
	}
	if !filepath.IsAbs(raw) {
		return "", fmt.Errorf("%w: local source_uri %q must be an absolute path", contracts.ErrInvalidArgument, sourceURI)
	}

	cleaned := filepath.Clean(raw)
	info, err := os.Lstat(cleaned)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("%w: local skill directory %q does not exist", contracts.ErrNotFound, cleaned)
		}
		return "", fmt.Errorf("lstat local skill directory %q: %w", cleaned, err)
	}
	if isSymlinkOrReparsePoint(cleaned, info) {
		return "", fmt.Errorf("%w: local skill directory %q must not be a symlink or reparse point", contracts.ErrPreconditionFailed, cleaned)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("%w: local skill path %q is not a directory", contracts.ErrInvalidArgument, cleaned)
	}
	return cleaned, nil
}

func validateSkillGitURI(raw string) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fmt.Errorf("%w: git source_uri is required", contracts.ErrInvalidArgument)
	}
	if strings.HasPrefix(trimmed, "-") {
		return fmt.Errorf("%w: git source_uri must not start with '-'", contracts.ErrInvalidArgument)
	}
	for _, r := range trimmed {
		if r == 0 || unicode.IsSpace(r) || unicode.IsControl(r) {
			return fmt.Errorf("%w: git source_uri contains invalid whitespace or control characters", contracts.ErrInvalidArgument)
		}
	}

	lower := strings.ToLower(trimmed)
	switch {
	case strings.HasPrefix(lower, "https://"), strings.HasPrefix(lower, "http://"), strings.HasPrefix(lower, "ssh://"):
		u, err := url.Parse(trimmed)
		if err != nil || strings.TrimSpace(u.Host) == "" || strings.HasPrefix(u.Host, "-") {
			return fmt.Errorf("%w: invalid git URL %q", contracts.ErrInvalidArgument, raw)
		}
		return nil
	case strings.HasPrefix(trimmed, "git@"):
		rest := strings.TrimPrefix(trimmed, "git@")
		colonIdx := strings.IndexByte(rest, ':')
		if colonIdx <= 0 || colonIdx+1 >= len(rest) {
			return fmt.Errorf("%w: invalid git@ SSH URI %q", contracts.ErrInvalidArgument, raw)
		}
		host := rest[:colonIdx]
		repoPath := rest[colonIdx+1:]
		if strings.HasPrefix(host, "-") || strings.ContainsAny(host, "/\\") || strings.TrimSpace(repoPath) == "" {
			return fmt.Errorf("%w: invalid git@ SSH URI %q", contracts.ErrInvalidArgument, raw)
		}
		return nil
	default:
		return fmt.Errorf("%w: unsupported git URI scheme in %q (allowed: https://, http://, ssh://, git@)", contracts.ErrInvalidArgument, raw)
	}
}

func cloneSkillGitSource(ctx context.Context, uri, targetSlug string) (skillDir string, cleanup func(), err error) {
	return cloneSkillGitSourceWithProxy(ctx, uri, targetSlug, nil)
}

func cloneSkillGitSourceWithProxy(ctx context.Context, uri, targetSlug string, proxyMgr *netproxy.Manager) (skillDir string, cleanup func(), err error) {
	tmpDir, err := os.MkdirTemp("", "verdor-skill-git-*")
	if err != nil {
		return "", nil, fmt.Errorf("create temp git clone dir: %w", err)
	}
	cleanupFn := func() { _ = os.RemoveAll(tmpDir) }

	cloneCtx := ctx
	if cloneCtx == nil {
		cloneCtx = context.Background()
	}
	cloneCtx, cancel := context.WithTimeout(cloneCtx, defaultSkillGitCloneTimeout)
	defer cancel()

	cmd := utility.NewHiddenCommandContext(cloneCtx, "git", "clone", "--depth", "1", "--single-branch", "--", uri, tmpDir)
	cmd.Env = buildSkillGitCloneEnv(proxyMgr)
	out, runErr := cmd.CombinedOutput()
	if runErr != nil {
		cleanupFn()
		if errors.Is(cloneCtx.Err(), context.DeadlineExceeded) || errors.Is(cloneCtx.Err(), context.Canceled) {
			return "", nil, cloneCtx.Err()
		}
		return "", nil, fmt.Errorf("git clone %q failed: %v (%s)", uri, runErr, strings.TrimSpace(string(out)))
	}

	located, locErr := locateClonedSkillDir(tmpDir, targetSlug)
	if locErr != nil {
		cleanupFn()
		return "", nil, locErr
	}
	return located, cleanupFn, nil
}

// buildSkillGitCloneEnv 按 design/0089 §4.1 为技能 Git 导入注入 ScopeApp 代理环境并经 FinalizeChildEnv 后置收口，
// 同时保留 GIT_TERMINAL_PROMPT=0、LC_ALL=C、GIT_CONFIG_NOSYSTEM=1 且绝不修改 GIT_SSH_COMMAND。
func buildSkillGitCloneEnv(proxyMgr *netproxy.Manager) []string {
	base := os.Environ()
	if proxyMgr != nil {
		base = proxyMgr.ApplyProcessEnv(base, netproxy.ScopeApp)
	}
	base = append(base, "GIT_TERMINAL_PROMPT=0", "LC_ALL=C", "GIT_CONFIG_NOSYSTEM=1")
	return netproxy.FinalizeChildEnv(base)
}

// locateClonedSkillDir 在浅克隆仓库根目录或唯一直接子目录中定位合法的 SKILL.md 所在目录。
func locateClonedSkillDir(cloneDir, preferredSlug string) (string, error) {
	rootDoc := filepath.Join(cloneDir, skillDocFileName)
	if st, err := os.Lstat(rootDoc); err == nil {
		if isSymlinkOrReparsePoint(rootDoc, st) || !st.Mode().IsRegular() {
			return "", fmt.Errorf("%w: cloned %s must be a regular non-symlink file", contracts.ErrPreconditionFailed, skillDocFileName)
		}
		return cloneDir, nil
	}

	entries, err := os.ReadDir(cloneDir)
	if err != nil {
		return "", fmt.Errorf("read cloned git dir: %w", err)
	}

	var matches []string
	var slugMatch string
	for _, entry := range entries {
		name := entry.Name()
		if name == ".git" || name == "" || name == "." || name == ".." {
			continue
		}
		subPath := filepath.Join(cloneDir, name)
		st, lErr := os.Lstat(subPath)
		if lErr != nil || isSymlinkOrReparsePoint(subPath, st) || !st.IsDir() {
			continue
		}
		docPath := filepath.Join(subPath, skillDocFileName)
		docSt, dErr := os.Lstat(docPath)
		if dErr != nil {
			continue
		}
		if isSymlinkOrReparsePoint(docPath, docSt) || !docSt.Mode().IsRegular() {
			return "", fmt.Errorf("%w: cloned %s/%s must be a regular non-symlink file", contracts.ErrPreconditionFailed, name, skillDocFileName)
		}
		matches = append(matches, subPath)
		if strings.EqualFold(name, preferredSlug) || sanitizeDerivedSlug(name) == preferredSlug {
			slugMatch = subPath
		}
	}

	if len(matches) == 1 {
		return matches[0], nil
	}
	if len(matches) > 1 {
		if slugMatch != "" {
			return slugMatch, nil
		}
		return "", fmt.Errorf("%w: multiple SKILL.md subdirectories found in git repository; specify slug matching one directory", contracts.ErrInvalidArgument)
	}
	return "", fmt.Errorf("%w: %s not found in repository root or immediate subdirectory", contracts.ErrNotFound, skillDocFileName)
}

func ensureSafeSkillsBaseDir(anchorDir string, relSegs ...string) (string, error) {
	cur := filepath.Clean(anchorDir)
	info, err := os.Stat(cur)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if mkErr := os.MkdirAll(cur, skillDirPerm); mkErr != nil {
				return "", fmt.Errorf("create anchor dir %q: %w", cur, mkErr)
			}
		} else {
			return "", fmt.Errorf("stat anchor dir %q: %w", cur, err)
		}
	} else if !info.IsDir() {
		return "", fmt.Errorf("%w: anchor path %q is not a directory", contracts.ErrPreconditionFailed, cur)
	}

	for _, seg := range relSegs {
		cur = filepath.Join(cur, seg)
		lInfo, lErr := os.Lstat(cur)
		if lErr == nil {
			if isSymlinkOrReparsePoint(cur, lInfo) || !lInfo.IsDir() {
				return "", fmt.Errorf("%w: skill directory segment %q must be a real directory (symlinks and reparse points forbidden)", contracts.ErrPreconditionFailed, cur)
			}
			continue
		}
		if !errors.Is(lErr, os.ErrNotExist) {
			return "", fmt.Errorf("lstat skill directory segment %q: %w", cur, lErr)
		}
		if mkErr := os.Mkdir(cur, skillDirPerm); mkErr != nil && !errors.Is(mkErr, os.ErrExist) {
			return "", fmt.Errorf("create skill directory %q: %w", cur, mkErr)
		}
		hardenSkillDir(cur)
		lInfo, lErr = os.Lstat(cur)
		if lErr != nil {
			return "", fmt.Errorf("re-stat skill directory segment %q: %w", cur, lErr)
		}
		if isSymlinkOrReparsePoint(cur, lInfo) || !lInfo.IsDir() {
			return "", fmt.Errorf("%w: skill directory segment %q must be a real directory (symlinks and reparse points forbidden)", contracts.ErrPreconditionFailed, cur)
		}
	}
	return cur, nil
}

// ensureSafeWorkspaceSkillsBaseDir 使用 os.OpenRoot 从已授权工作区根目录逐级验真/创建 .agents/skills，
// 防止工作区内 .agents 或 .agents/skills 被替换为指向工作区外的软链/重解析点（incidents/0007）。
func ensureSafeWorkspaceSkillsBaseDir(validWSRoot string) (string, error) {
	wsRoot, err := os.OpenRoot(validWSRoot)
	if err != nil {
		return "", workspacePathError(err)
	}
	defer func() { _ = wsRoot.Close() }()

	ensureChildDir := func(parent *os.Root, parentPath, seg string) (*os.Root, string, error) {
		childPath := filepath.Join(parentPath, seg)
		if lInfo, lErr := os.Lstat(childPath); lErr == nil {
			if isSymlinkOrReparsePoint(childPath, lInfo) || !lInfo.IsDir() {
				return nil, "", fmt.Errorf("%w: workspace skill directory %q must be a real directory (symlinks and reparse points forbidden)", contracts.ErrPreconditionFailed, childPath)
			}
		} else if errors.Is(lErr, os.ErrNotExist) {
			if mkErr := parent.Mkdir(seg, skillDirPerm); mkErr != nil && !errors.Is(mkErr, os.ErrExist) {
				return nil, "", fmt.Errorf("create workspace skill directory %q: %w", childPath, mkErr)
			}
			hardenSkillDir(childPath)
		} else {
			return nil, "", fmt.Errorf("lstat workspace skill directory %q: %w", childPath, lErr)
		}

		rInfo, rErr := parent.Lstat(seg)
		if rErr != nil {
			return nil, "", workspacePathError(rErr)
		}
		if rInfo.Mode()&os.ModeSymlink != 0 || !rInfo.IsDir() {
			return nil, "", fmt.Errorf("%w: workspace skill directory %q must be a real directory", contracts.ErrPreconditionFailed, childPath)
		}
		childRoot, oErr := parent.OpenRoot(seg)
		if oErr != nil {
			return nil, "", workspacePathError(oErr)
		}
		return childRoot, childPath, nil
	}

	agentsRoot, agentsPath, err := ensureChildDir(wsRoot, validWSRoot, ".agents")
	if err != nil {
		return "", err
	}
	defer func() { _ = agentsRoot.Close() }()

	skillsRoot, skillsPath, err := ensureChildDir(agentsRoot, agentsPath, "skills")
	if err != nil {
		return "", err
	}
	_ = skillsRoot.Close()
	return skillsPath, nil
}

type copiedSkillSummary struct {
	displayName   string
	description   string
	hasReferences bool
}

type skillCopyQuota struct {
	fileCount  int
	totalBytes int64
}

// copyValidatedSkillDir 通过 os.OpenRoot 校验并复制 SKILL.md 及可选 references/、assets/ 子树至 stageDir。
// 严格跳过 .git，遇到任何符号链接/重解析点、超限文件或非常规文件立即拒绝，绝不执行任何脚本。
func copyValidatedSkillDir(ctx context.Context, srcDir, stageDir, slug string) (copiedSkillSummary, error) {
	srcRoot, err := os.OpenRoot(srcDir)
	if err != nil {
		return copiedSkillSummary{}, fmt.Errorf("open skill source root %q: %w", srcDir, err)
	}
	defer func() { _ = srcRoot.Close() }()

	docContent, err := readValidatedSkillDoc(srcRoot, srcDir)
	if err != nil {
		return copiedSkillSummary{}, err
	}

	docBytes := []byte(docContent)
	dstDocPath := filepath.Join(stageDir, skillDocFileName)
	if err := os.WriteFile(dstDocPath, docBytes, skillFilePerm); err != nil {
		return copiedSkillSummary{}, fmt.Errorf("write staged %s: %w", skillDocFileName, err)
	}
	hardenSkillFile(dstDocPath)

	quota := &skillCopyQuota{
		fileCount:  1,
		totalBytes: int64(len(docBytes)),
	}

	hasReferences := false
	for _, sub := range []string{skillReferencesSubdir, skillAssetsSubdir} {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return copiedSkillSummary{}, err
			}
		}
		subSrcPath := filepath.Join(srcDir, sub)
		lInfo, lErr := os.Lstat(subSrcPath)
		if lErr != nil {
			if errors.Is(lErr, os.ErrNotExist) {
				continue
			}
			return copiedSkillSummary{}, fmt.Errorf("lstat %s: %w", sub, lErr)
		}
		if isSymlinkOrReparsePoint(subSrcPath, lInfo) {
			return copiedSkillSummary{}, fmt.Errorf("%w: symlink or reparse point forbidden at %q", contracts.ErrPreconditionFailed, sub)
		}
		if !lInfo.IsDir() {
			return copiedSkillSummary{}, fmt.Errorf("%w: %q must be a directory", contracts.ErrInvalidArgument, sub)
		}

		subRoot, oErr := srcRoot.OpenRoot(sub)
		if oErr != nil {
			return copiedSkillSummary{}, fmt.Errorf("open %s root: %w", sub, oErr)
		}
		subDstPath := filepath.Join(stageDir, sub)
		if mkErr := os.Mkdir(subDstPath, skillDirPerm); mkErr != nil {
			_ = subRoot.Close()
			return copiedSkillSummary{}, fmt.Errorf("create staged %s dir: %w", sub, mkErr)
		}
		hardenSkillDir(subDstPath)

		copyErr := copySkillSubtree(ctx, subRoot, subSrcPath, subDstPath, ".", 1, quota)
		_ = subRoot.Close()
		if copyErr != nil {
			return copiedSkillSummary{}, copyErr
		}
		if sub == skillReferencesSubdir {
			hasReferences = true
		}
	}

	parsedName, desc := parseSkillMarkdownContent(docContent)
	if parsedName == "" {
		parsedName = slug
	}
	return copiedSkillSummary{
		displayName:   parsedName,
		description:   desc,
		hasReferences: hasReferences,
	}, nil
}

func copySkillSubtree(
	ctx context.Context,
	subRoot *os.Root,
	srcSubBase, dstSubBase, relDir string,
	depth int,
	quota *skillCopyQuota,
) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if depth > maxSkillImportDepth {
		return fmt.Errorf("%w: skill directory nesting exceeds max depth %d", contracts.ErrInvalidArgument, maxSkillImportDepth)
	}

	dirFile, err := subRoot.Open(relDir)
	if err != nil {
		return fmt.Errorf("open subdir %q: %w", relDir, err)
	}
	entries, err := dirFile.ReadDir(-1)
	_ = dirFile.Close()
	if err != nil {
		return fmt.Errorf("read subdir %q: %w", relDir, err)
	}

	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Name() < entries[j].Name()
	})

	for _, entry := range entries {
		name := entry.Name()
		if name == "" || name == "." || name == ".." || name == ".git" {
			continue
		}
		if strings.ContainsAny(name, `/\`) || strings.ContainsRune(name, 0) {
			return fmt.Errorf("%w: invalid entry name %q", contracts.ErrInvalidArgument, name)
		}

		childRel := name
		if relDir != "." {
			childRel = path.Join(relDir, name)
		}
		childSrcPath := filepath.Join(srcSubBase, filepath.FromSlash(childRel))
		childDstPath := filepath.Join(dstSubBase, filepath.FromSlash(childRel))

		lInfo, lErr := os.Lstat(childSrcPath)
		if lErr != nil {
			return fmt.Errorf("lstat %q: %w", childRel, lErr)
		}
		if isSymlinkOrReparsePoint(childSrcPath, lInfo) {
			return fmt.Errorf("%w: symlink or reparse point forbidden at %q", contracts.ErrPreconditionFailed, childRel)
		}
		rInfo, rErr := subRoot.Lstat(childRel)
		if rErr != nil {
			return fmt.Errorf("root lstat %q: %w", childRel, rErr)
		}
		if rInfo.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: symlink forbidden at %q", contracts.ErrPreconditionFailed, childRel)
		}

		if lInfo.IsDir() {
			if err := os.Mkdir(childDstPath, skillDirPerm); err != nil {
				return fmt.Errorf("mkdir staged %q: %w", childRel, err)
			}
			hardenSkillDir(childDstPath)
			if err := copySkillSubtree(ctx, subRoot, srcSubBase, dstSubBase, childRel, depth+1, quota); err != nil {
				return err
			}
			continue
		}

		if !lInfo.Mode().IsRegular() || !rInfo.Mode().IsRegular() {
			return fmt.Errorf("%w: non-regular file forbidden at %q", contracts.ErrInvalidArgument, childRel)
		}
		if lInfo.Size() > maxSkillImportFileBytes {
			return fmt.Errorf("%w: file %q exceeds %d bytes limit", contracts.ErrInvalidArgument, childRel, maxSkillImportFileBytes)
		}

		quota.fileCount++
		if quota.fileCount > maxSkillImportFiles {
			return fmt.Errorf("%w: skill exceeds max file count %d", contracts.ErrInvalidArgument, maxSkillImportFiles)
		}

		f, openErr := subRoot.Open(childRel)
		if openErr != nil {
			return fmt.Errorf("open %q: %w", childRel, openErr)
		}
		data, exceeded, readErr := utility.ReadLimited(f, maxSkillImportFileBytes)
		_ = f.Close()
		if readErr != nil {
			return fmt.Errorf("read %q: %w", childRel, readErr)
		}
		if exceeded {
			return fmt.Errorf("%w: file %q exceeds %d bytes limit", contracts.ErrInvalidArgument, childRel, maxSkillImportFileBytes)
		}

		quota.totalBytes += int64(len(data))
		if quota.totalBytes > maxSkillImportTotalBytes {
			return fmt.Errorf("%w: skill total size exceeds %d bytes limit", contracts.ErrInvalidArgument, maxSkillImportTotalBytes)
		}

		if err := os.WriteFile(childDstPath, data, skillFilePerm); err != nil {
			return fmt.Errorf("write staged %q: %w", childRel, err)
		}
		hardenSkillFile(childDstPath)
	}
	return nil
}

// parseSkillMarkdownContent 解析 SKILL.md 的 Frontmatter（name / description），缺省时退化提取正文首段单行摘要。
func parseSkillMarkdownContent(content string) (name, description string) {
	trimmed := strings.TrimPrefix(content, "\uFEFF")
	normalized := strings.ReplaceAll(trimmed, "\r\n", "\n")
	name, description = parseSkillFrontmatter(normalized)
	name = strings.TrimSpace(name)
	description = normalizeSkillSingleLineDescription(description)
	if description != "" {
		return name, description
	}

	lines := strings.Split(normalized, "\n")
	bodyStart := 0
	if len(lines) > 0 && strings.TrimSpace(lines[0]) == "---" {
		for i := 1; i < len(lines); i++ {
			t := strings.TrimSpace(lines[i])
			if t == "---" || t == "..." {
				bodyStart = i + 1
				break
			}
		}
	}
	var (
		paraLines []string
		heading   string
		inFence   bool
	)
	for _, rawLine := range lines[bodyStart:] {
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
		description = normalizeSkillSingleLineDescription(strings.Join(paraLines, " "))
	} else {
		description = normalizeSkillSingleLineDescription(heading)
	}
	return name, description
}

func normalizeSkillSingleLineDescription(raw string) string {
	fields := strings.Fields(raw)
	if len(fields) == 0 {
		return ""
	}
	joined := strings.Join(fields, " ")
	if utf8.RuneCountInString(joined) > maxSkillDescriptionRunes {
		prefix := utility.RunePrefix(joined, maxSkillDescriptionRunes-1)
		if !utf8.ValidString(prefix) {
			prefix = string([]rune(prefix))
		}
		return prefix + "…"
	}
	return joined
}

var _ fs.FileInfo
