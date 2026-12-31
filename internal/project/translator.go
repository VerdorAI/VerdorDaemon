package project

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出跨平台路径规范化与 Windows 路径辅助函数
// ==============================

// StripWindowsExtendedPrefix 剥离 Windows 扩展长路径前缀（\\?\、\\?\UNC\、\??\、\??\UNC\），
// 还原面向用户展示的常规路径格式并保留原始大小写。
func StripWindowsExtendedPrefix(raw string) string {
	return utility.StripWindowsExtendedPrefix(raw)
}

// EnsureWindowsLongPath 为 Windows 绝对路径（盘符路径或 UNC 路径）补全 \\?\ 或 \\?\UNC\ 扩展前缀，
// 以规避 Win32 API 的 MAX_PATH (260) 限制；若非 Windows 绝对路径则返回原值。
func EnsureWindowsLongPath(raw string) string {
	return utility.EnsureWindowsLongPath(raw)
}

// IsWindowsStyleAbsPath 判断路径是否为 Windows 绝对路径（盘符路径、UNC 路径或带 \\?\ / \??\ 前缀）。
func IsWindowsStyleAbsPath(raw string) bool {
	p := strings.TrimSpace(raw)
	if p == "" {
		return false
	}
	if strings.HasPrefix(p, `\\?\`) || strings.HasPrefix(p, `\??\`) || strings.HasPrefix(p, `\\`) {
		return true
	}
	return utility.IsWindowsDrivePath(p)
}

// NormalizePathKeyForPlatform 按指定平台规则生成用于唯一索引与前缀匹配的规范化路径键。
// 当 isWindows 为 true 或输入本身为 Windows 风格绝对路径时，剥离 \\?\、统一转为 / 分隔、
// 折叠冗余段并执行全小写归一化；Unix 平台则保留大小写并清洗冗余斜杠。
func NormalizePathKeyForPlatform(rawPath string, isWindows bool) string {
	stripped := StripWindowsExtendedPrefix(rawPath)
	if stripped == "" {
		return ""
	}
	if isWindows || IsWindowsStyleAbsPath(stripped) {
		return normalizeWindowsPathKey(stripped)
	}
	cleaned := path.Clean(strings.ReplaceAll(stripped, `\`, "/"))
	if cleaned != "/" {
		cleaned = strings.TrimRight(cleaned, "/")
	}
	return cleaned
}

// NormalizePathKey 在当前宿主机上尽力解析真实符号链接（含 macOS /tmp -> /private/tmp、
// /var -> /private/var）后生成跨平台规范化比对键。
func NormalizePathKey(rawPath string) string {
	trimmed := strings.TrimSpace(rawPath)
	if trimmed == "" {
		return ""
	}
	if IsWindowsStyleAbsPath(trimmed) && runtime.GOOS != "windows" {
		return NormalizePathKeyForPlatform(trimmed, true)
	}
	resolved := resolveSymlinksBestEffort(trimmed)
	return NormalizePathKeyForPlatform(resolved, runtime.GOOS == "windows")
}

// ==============================
// 导出双向 PathTranslator 与授权挂载路径解析方法
// ==============================

// TranslateProjectPaths 批量执行虚拟投影路径与真实物理路径之间的双向转义。
// direction 须为 VIRTUAL_TO_REAL 或 REAL_TO_VIRTUAL；atUnixMs > 0 时按历史时间窗还原。
// VIRTUAL_TO_REAL 方向自动复用 [Manager.NewVirtualPathResolver] 预加载项目与挂载历史修订表，消除 N+1 查库（BUG 0199）。
func (m *Manager) TranslateProjectPaths(
	ctx context.Context,
	projectID string,
	direction corev1.PathTranslateDirection,
	paths []string,
	atUnixMs int64,
) ([]contracts.PathTranslationResult, error) {
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		return nil, fmt.Errorf("%w: project_id is required", contracts.ErrInvalidArgument)
	}
	if direction != corev1.PathTranslateDirection_PATH_TRANSLATE_DIRECTION_VIRTUAL_TO_REAL &&
		direction != corev1.PathTranslateDirection_PATH_TRANSLATE_DIRECTION_REAL_TO_VIRTUAL {
		return nil, fmt.Errorf("%w: unsupported path translate direction %v", contracts.ErrInvalidArgument, direction)
	}

	if direction == corev1.PathTranslateDirection_PATH_TRANSLATE_DIRECTION_VIRTUAL_TO_REAL {
		resolver, err := m.NewVirtualPathResolver(ctx, projectID)
		if err != nil {
			return nil, err
		}
		out := make([]contracts.PathTranslationResult, 0, len(paths))
		for _, p := range paths {
			res, err := resolver(p, atUnixMs)
			if err != nil {
				return nil, err
			}
			out = append(out, res)
		}
		return out, nil
	}

	if _, err := m.store.GetProject(ctx, projectID); err != nil {
		return nil, err
	}
	mounts, err := m.store.ListProjectMounts(ctx, projectID, false)
	if err != nil {
		return nil, err
	}

	out := make([]contracts.PathTranslationResult, 0, len(paths))
	for _, p := range paths {
		out = append(out, translateRealToVirtualWithMounts(mounts, p))
	}
	return out, nil
}

// TranslateVirtualToReal 将单条虚拟投影路径（绝对路径或 <mount_alias>/<rel> 相对路径）
// 还原为真实物理路径；当 atUnixMs > 0 时按 project_mount_revisions 历史时间窗精准还原，
// 出口自动剥离 \\?\ 前缀。未命中或路径包含越界穿越时返回 Matched=false 并保留原路径。
func (m *Manager) TranslateVirtualToReal(ctx context.Context, projectID, inputPath string, atUnixMs int64) (contracts.PathTranslationResult, error) {
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		return contracts.PathTranslationResult{}, fmt.Errorf("%w: project_id is required", contracts.ErrInvalidArgument)
	}
	proj, err := m.store.GetProject(ctx, projectID)
	if err != nil {
		return contracts.PathTranslationResult{}, err
	}
	mounts, err := m.store.ListProjectMounts(ctx, projectID, false)
	if err != nil {
		return contracts.PathTranslationResult{}, err
	}
	return m.translateVirtualToRealWithState(ctx, proj, mounts, inputPath, atUnixMs)
}

// VirtualPathResolver 是为单次快照或批量翻译预加载项目元数据、活跃挂载与历史修订后的纯内存路径还原函数（BUG 0199）。
type VirtualPathResolver = func(inputPath string, atUnixMs int64) (contracts.PathTranslationResult, error)

// NewVirtualPathResolver 为单次快照/批量响应一次性预加载指定虚拟项目的元数据、活跃挂载与全部历史挂载修订，
// 返回纯内存路径还原函数，彻底消除批量消息/事件翻译时的 N+1 SQLite 查询风暴（BUG 0199）。
func (m *Manager) NewVirtualPathResolver(
	ctx context.Context,
	projectID string,
) (VirtualPathResolver, error) {
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		return nil, fmt.Errorf("%w: project_id is required", contracts.ErrInvalidArgument)
	}
	proj, err := m.store.GetProject(ctx, projectID)
	if err != nil {
		return nil, err
	}
	mounts, err := m.store.ListProjectMounts(ctx, projectID, false)
	if err != nil {
		return nil, err
	}
	revisions, err := m.store.ListProjectMountRevisions(ctx, projectID)
	if err != nil {
		return nil, err
	}
	// ListProjectMountRevisions 已按 effective_from_unix_ms DESC, rowid DESC 排序，
	// 过滤 detach 后按原序分桶即可在内存中与 FindProjectMountRevisionAt 语义 1:1 对齐。
	revsByAlias := make(map[string][]*contracts.ProjectMountRevisionRecord, len(mounts))
	for _, rev := range revisions {
		if rev == nil || rev.Action == "detach" {
			continue
		}
		revsByAlias[rev.MountAlias] = append(revsByAlias[rev.MountAlias], rev)
	}

	return func(inputPath string, atUnixMs int64) (contracts.PathTranslationResult, error) {
		unmatched := contracts.PathTranslationResult{
			InputPath:      inputPath,
			TranslatedPath: StripWindowsExtendedPrefix(inputPath),
			Matched:        false,
		}
		if strings.TrimSpace(inputPath) == "" {
			return unmatched, nil
		}
		alias, relSegs, ok := extractVirtualAliasAndRel(proj.ProjectionDir, inputPath)
		if !ok || alias == "" || isReservedProjectionEntry(alias) {
			return unmatched, nil
		}

		var (
			targetBase  string
			mountID     string
			mountAlias  string
			isTempClone bool
		)
		if atUnixMs > 0 {
			var matchedRev *contracts.ProjectMountRevisionRecord
			for _, rev := range revsByAlias[alias] {
				if rev.EffectiveFromUnixMs <= atUnixMs && (rev.EffectiveToUnixMs == 0 || rev.EffectiveToUnixMs > atUnixMs) {
					matchedRev = rev
					break
				}
			}
			if matchedRev == nil {
				return unmatched, nil
			}
			targetBase = StripWindowsExtendedPrefix(matchedRev.TargetPath)
			mountID = matchedRev.MountID
			mountAlias = matchedRev.MountAlias
			isTempClone = isTempCloneRevision(proj, matchedRev)
		} else {
			isWin := runtime.GOOS == "windows" || IsWindowsStyleAbsPath(inputPath) || IsWindowsStyleAbsPath(proj.ProjectionDir)
			var matched *contracts.ProjectMountRecord
			for _, mount := range mounts {
				if mount == nil || mount.Status == contracts.MountStatusDetached {
					continue
				}
				if mount.MountAlias == alias || (isWin && strings.EqualFold(mount.MountAlias, alias)) {
					matched = mount
					break
				}
			}
			if matched == nil {
				return unmatched, nil
			}
			targetBase = StripWindowsExtendedPrefix(matched.ActiveTargetPath)
			mountID = matched.MountID
			mountAlias = matched.MountAlias
			isTempClone = matched.IsTempClone()
		}

		if isTempClone {
			return contracts.PathTranslationResult{
				InputPath:      inputPath,
				TranslatedPath: formatTempCloneDisplayPath(mountAlias, relSegs),
				MountID:        mountID,
				MountAlias:     mountAlias,
				Matched:        true,
			}, nil
		}

		translated := joinRealTargetPath(targetBase, relSegs)
		return contracts.PathTranslationResult{
			InputPath:      inputPath,
			TranslatedPath: StripWindowsExtendedPrefix(translated),
			MountID:        mountID,
			MountAlias:     mountAlias,
			Matched:        true,
		}, nil
	}, nil
}

// TranslateRealToVirtual 将单条真实物理路径按跨平台规范化比对键匹配至当前虚拟项目的
// 活跃挂载，转义为 <mount_alias> 或 <mount_alias>/<rel> 形式。
func (m *Manager) TranslateRealToVirtual(ctx context.Context, projectID, inputPath string) (contracts.PathTranslationResult, error) {
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		return contracts.PathTranslationResult{}, fmt.Errorf("%w: project_id is required", contracts.ErrInvalidArgument)
	}
	if _, err := m.store.GetProject(ctx, projectID); err != nil {
		return contracts.PathTranslationResult{}, err
	}
	mounts, err := m.store.ListProjectMounts(ctx, projectID, false)
	if err != nil {
		return contracts.PathTranslationResult{}, err
	}
	return translateRealToVirtualWithMounts(mounts, inputPath), nil
}

// ResolveAuthorizedMountPath 校验 virtualOrProjPath 严格落在 paths.ProjectsDir/<project_hash>/<mount_alias>(/<rel>)?
// 内且对应挂载处于 active 状态，强拦截 .. 路径穿越、保留文件名及未授权别名。
// 返回所属 projectID、活跃挂载记录与纯净 POSIX 相对路径，供调用方对 active_target_path 开启 os.OpenRoot。
func (m *Manager) ResolveAuthorizedMountPath(ctx context.Context, virtualOrProjPath string) (string, *contracts.ProjectMountRecord, string, error) {
	raw := strings.TrimSpace(virtualOrProjPath)
	if raw == "" {
		return "", nil, "", fmt.Errorf("%w: virtual path is required", contracts.ErrInvalidArgument)
	}
	if strings.ContainsRune(raw, 0) {
		return "", nil, "", fmt.Errorf("%w: path contains NUL byte", contracts.ErrInvalidArgument)
	}

	stripped := StripWindowsExtendedPrefix(raw)
	isWin := runtime.GOOS == "windows" || IsWindowsStyleAbsPath(stripped)
	if !isWin && !strings.HasPrefix(stripped, "/") {
		return "", nil, "", fmt.Errorf("%w: virtual path %q must be absolute", contracts.ErrInvalidArgument, raw)
	}
	if isWin && !IsWindowsStyleAbsPath(stripped) {
		return "", nil, "", fmt.Errorf("%w: virtual path %q must be absolute", contracts.ErrInvalidArgument, raw)
	}

	suffix, ok := extractRawSuffixUnderProjectsDir(stripped, m.paths.ProjectsDir, isWin)
	if !ok {
		return "", nil, "", fmt.Errorf("%w: path %q is outside projects projection root", contracts.ErrInvalidArgument, raw)
	}

	rawSegments := splitRawSlashSegments(suffix)
	if len(rawSegments) < 2 {
		return "", nil, "", fmt.Errorf("%w: path %q must address <project_hash>/<mount_alias>", contracts.ErrInvalidArgument, raw)
	}
	for _, seg := range rawSegments {
		if seg == ".." {
			return "", nil, "", fmt.Errorf("%w: path traversal (..) is forbidden in %q", contracts.ErrInvalidArgument, raw)
		}
	}

	// 在禁止 .. 的前提下过滤无害的 "." 段。
	cleanSegs := make([]string, 0, len(rawSegments))
	for _, seg := range rawSegments {
		if seg == "." || seg == "" {
			continue
		}
		cleanSegs = append(cleanSegs, seg)
	}
	if len(cleanSegs) < 2 {
		return "", nil, "", fmt.Errorf("%w: path %q must address <project_hash>/<mount_alias>", contracts.ErrInvalidArgument, raw)
	}

	projectHash := cleanSegs[0]
	mountAlias := cleanSegs[1]
	relSegs := cleanSegs[2:]

	if !isValidProjectHash(projectHash) {
		return "", nil, "", fmt.Errorf("%w: invalid project hash %q", contracts.ErrInvalidArgument, projectHash)
	}
	if isReservedProjectionEntry(mountAlias) {
		return "", nil, "", fmt.Errorf("%w: mount alias %q is reserved", contracts.ErrInvalidArgument, mountAlias)
	}

	proj, err := m.store.GetProjectByHash(ctx, projectHash)
	if err != nil {
		return "", nil, "", err
	}

	mounts, err := m.store.ListProjectMounts(ctx, proj.ProjectID, false)
	if err != nil {
		return "", nil, "", err
	}

	var matched *contracts.ProjectMountRecord
	for _, mount := range mounts {
		if mount == nil {
			continue
		}
		if mount.MountAlias == mountAlias || (isWin && strings.EqualFold(mount.MountAlias, mountAlias)) {
			matched = mount
			break
		}
	}
	if matched == nil {
		return "", nil, "", fmt.Errorf("%w: mount alias %q is not authorized in project %q", contracts.ErrNotFound, mountAlias, proj.ProjectID)
	}
	if matched.Status != contracts.MountStatusActive {
		return "", nil, "", fmt.Errorf("%w: mount %q (%s) is not active (status=%s)", contracts.ErrPreconditionFailed, matched.MountAlias, matched.MountID, matched.Status)
	}

	relPath := strings.Join(relSegs, "/")
	return proj.ProjectID, matched, relPath, nil
}

// ==============================
// 私有转义核心与路径辅助
// ==============================

func buildMountPointReparseBuffer(targetPath string) ([]byte, error) {
	buf, err := utility.BuildMountPointReparseBuffer(targetPath)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", contracts.ErrInvalidArgument, err)
	}
	return buf, nil
}

func (m *Manager) translateVirtualToRealWithState(
	ctx context.Context,
	proj *contracts.ProjectRecord,
	mounts []*contracts.ProjectMountRecord,
	inputPath string,
	atUnixMs int64,
) (contracts.PathTranslationResult, error) {
	unmatched := contracts.PathTranslationResult{
		InputPath:      inputPath,
		TranslatedPath: StripWindowsExtendedPrefix(inputPath),
		Matched:        false,
	}
	if strings.TrimSpace(inputPath) == "" {
		return unmatched, nil
	}

	alias, relSegs, ok := extractVirtualAliasAndRel(proj.ProjectionDir, inputPath)
	if !ok || alias == "" || isReservedProjectionEntry(alias) {
		return unmatched, nil
	}

	var (
		targetBase  string
		mountID     string
		mountAlias  string
		isTempClone bool
	)

	if atUnixMs > 0 {
		rev, err := m.store.FindProjectMountRevisionAt(ctx, proj.ProjectID, alias, atUnixMs)
		if err != nil {
			if errors.Is(err, contracts.ErrNotFound) {
				return unmatched, nil
			}
			return contracts.PathTranslationResult{}, err
		}
		targetBase = StripWindowsExtendedPrefix(rev.TargetPath)
		mountID = rev.MountID
		mountAlias = rev.MountAlias
		isTempClone = isTempCloneRevision(proj, rev)
	} else {
		isWin := runtime.GOOS == "windows" || IsWindowsStyleAbsPath(inputPath) || IsWindowsStyleAbsPath(proj.ProjectionDir)
		var matched *contracts.ProjectMountRecord
		for _, mount := range mounts {
			if mount == nil || mount.Status == contracts.MountStatusDetached {
				continue
			}
			if mount.MountAlias == alias || (isWin && strings.EqualFold(mount.MountAlias, alias)) {
				matched = mount
				break
			}
		}
		if matched == nil {
			return unmatched, nil
		}
		targetBase = StripWindowsExtendedPrefix(matched.ActiveTargetPath)
		mountID = matched.MountID
		mountAlias = matched.MountAlias
		isTempClone = matched.IsTempClone()
	}

	if isTempClone {
		return contracts.PathTranslationResult{
			InputPath:      inputPath,
			TranslatedPath: formatTempCloneDisplayPath(mountAlias, relSegs),
			MountID:        mountID,
			MountAlias:     mountAlias,
			Matched:        true,
		}, nil
	}

	translated := joinRealTargetPath(targetBase, relSegs)
	return contracts.PathTranslationResult{
		InputPath:      inputPath,
		TranslatedPath: StripWindowsExtendedPrefix(translated),
		MountID:        mountID,
		MountAlias:     mountAlias,
		Matched:        true,
	}, nil
}

func translateRealToVirtualWithMounts(mounts []*contracts.ProjectMountRecord, inputPath string) contracts.PathTranslationResult {
	unmatched := contracts.PathTranslationResult{
		InputPath:      inputPath,
		TranslatedPath: inputPath,
		Matched:        false,
	}
	raw := strings.TrimSpace(inputPath)
	if raw == "" || len(mounts) == 0 {
		return unmatched
	}

	isWinInput := IsWindowsStyleAbsPath(raw)
	inputKeyDirect := NormalizePathKeyForPlatform(raw, runtime.GOOS == "windows" || isWinInput)
	inputKeyResolved := inputKeyDirect
	if !isWinInput || runtime.GOOS == "windows" {
		inputKeyResolved = NormalizePathKey(raw)
	}

	var (
		bestMount   *contracts.ProjectMountRecord
		bestRel     string
		bestRootLen = -1
		bestPrimary bool
	)

	tryCandidate := func(mount *contracts.ProjectMountRecord, rootPath string, isPrimary bool) {
		if strings.TrimSpace(rootPath) == "" {
			return
		}
		isWinRoot := IsWindowsStyleAbsPath(rootPath)
		rootKeyDirect := NormalizePathKeyForPlatform(rootPath, runtime.GOOS == "windows" || isWinRoot)
		rootKeyResolved := rootKeyDirect
		if !isWinRoot || runtime.GOOS == "windows" {
			rootKeyResolved = NormalizePathKey(rootPath)
		}

		// 优先使用规范解析键（处理 macOS /tmp -> /private/tmp），再回退直比键（兼容离线/跨平台风格测试路径）。
		rel, matched := matchNormalizedPrefix(inputKeyResolved, rootKeyResolved)
		matchKeyLen := len(rootKeyResolved)
		if !matched {
			rel, matched = matchNormalizedPrefix(inputKeyDirect, rootKeyDirect)
			matchKeyLen = len(rootKeyDirect)
		}
		if !matched {
			return
		}

		// 选择最长前缀匹配；相同前缀长度时，ActiveTargetPath 优先于 OriginRootPath。
		if matchKeyLen > bestRootLen || (matchKeyLen == bestRootLen && isPrimary && !bestPrimary) {
			bestMount = mount
			bestRel = rel
			bestRootLen = matchKeyLen
			bestPrimary = isPrimary
		}
	}

	for _, mount := range mounts {
		if mount == nil || mount.Status == contracts.MountStatusDetached {
			continue
		}
		tryCandidate(mount, mount.ActiveTargetPath, true)
		if mount.OriginRootPath != mount.ActiveTargetPath {
			tryCandidate(mount, mount.OriginRootPath, false)
		}
	}

	if bestMount == nil {
		return unmatched
	}

	// 使用原始输入中保留大小写的相对后缀（在 Windows 下大小写不敏感匹配但尽量保留用户输入的文件名大小写）。
	preservedRel := preserveRelativeCase(raw, bestRel)
	virtualPath := bestMount.MountAlias
	if preservedRel != "" {
		virtualPath = bestMount.MountAlias + "/" + preservedRel
	}
	return contracts.PathTranslationResult{
		InputPath:      inputPath,
		TranslatedPath: virtualPath,
		MountID:        bestMount.MountID,
		MountAlias:     bestMount.MountAlias,
		Matched:        true,
	}
}

func extractVirtualAliasAndRel(projectionDir, inputPath string) (string, []string, bool) {
	stripped := StripWindowsExtendedPrefix(inputPath)
	isWinProj := IsWindowsStyleAbsPath(projectionDir)
	isWinInput := IsWindowsStyleAbsPath(stripped)
	isAbs := strings.HasPrefix(stripped, "/") || isWinInput

	var rawSuffix string
	if isAbs {
		var ok bool
		rawSuffix, ok = extractRawSuffixUnderProjectsDir(stripped, projectionDir, runtime.GOOS == "windows" || isWinProj || isWinInput)
		if !ok {
			return "", nil, false
		}
	} else {
		rawSuffix = stripped
	}

	segs := splitRawSlashSegments(rawSuffix)
	if len(segs) == 0 {
		return "", nil, false
	}

	// 严格禁止 .. 穿越跳出目标挂载。
	cleanSegs := make([]string, 0, len(segs))
	for _, seg := range segs {
		if seg == ".." {
			return "", nil, false
		}
		if seg == "." || seg == "" {
			continue
		}
		cleanSegs = append(cleanSegs, seg)
	}
	if len(cleanSegs) == 0 {
		return "", nil, false
	}
	return cleanSegs[0], cleanSegs[1:], true
}

func extractRawSuffixUnderProjectsDir(inputStripped, baseDir string, isWin bool) (string, bool) {
	if strings.TrimSpace(baseDir) == "" {
		return "", false
	}

	// 生成候选基路径：原始 baseDir 与解析软链后的 baseDir（兼容 macOS /var -> /private/var）。
	candidates := []string{StripWindowsExtendedPrefix(baseDir)}
	if !isWin || runtime.GOOS == "windows" {
		if resolvedBase := resolveSymlinksBestEffort(baseDir); resolvedBase != "" && resolvedBase != candidates[0] {
			candidates = append(candidates, StripWindowsExtendedPrefix(resolvedBase))
		}
	}

	// 同样对输入路径的前缀部分尝试直接匹配，若输入位于 macOS /tmp 等别名下再解析基前缀。
	inputSlash := strings.ReplaceAll(inputStripped, `\`, "/")
	for _, base := range candidates {
		if suffix, ok := trimExactPathPrefix(inputSlash, strings.ReplaceAll(base, `\`, "/"), isWin); ok {
			return suffix, true
		}
	}

	// 仅在非 Windows 风格或宿主为 Windows 时，将输入前缀（不含可能含 .. 的尾部）做祖先 EvalSymlinks 兜底。
	if !isWin || runtime.GOOS == "windows" {
		if suffix, ok := matchResolvedPrefixPreservingTail(inputStripped, candidates, isWin); ok {
			return suffix, true
		}
	}
	return "", false
}

func matchResolvedPrefixPreservingTail(inputStripped string, baseCandidates []string, isWin bool) (string, bool) {
	// 按首段存在的祖先解析，绝不让 filepath.Clean 消解尾部可能存在的 ".."！
	rawSlash := strings.ReplaceAll(inputStripped, `\`, "/")
	rawSegs := splitRawSlashSegments(rawSlash)
	if len(rawSegs) == 0 {
		return "", false
	}

	// 逐前缀扩展，寻找与 baseCandidates 规范化键一致的最长前缀，从而完整保留尾部原始段（含 ".."）。
	baseKeys := make(map[string]struct{}, len(baseCandidates))
	for _, b := range baseCandidates {
		baseKeys[NormalizePathKeyForPlatform(b, isWin)] = struct{}{}
	}

	prefix := ""
	if strings.HasPrefix(rawSlash, "/") {
		prefix = "/"
	}
	for i, seg := range rawSegs {
		if seg == ".." {
			// 在匹配到投影根之前遇到 .. 则直接拒绝，防止通过 .. 绕过校验。
			return "", false
		}
		if prefix == "/" {
			prefix = "/" + seg
		} else if prefix == "" {
			prefix = seg
		} else {
			prefix = prefix + "/" + seg
		}
		resolvedPrefix := resolveSymlinksBestEffort(prefix)
		if _, hit := baseKeys[NormalizePathKeyForPlatform(resolvedPrefix, isWin)]; hit {
			return strings.Join(rawSegs[i+1:], "/"), true
		}
	}
	return "", false
}

func trimExactPathPrefix(inputSlash, baseSlash string, caseInsensitive bool) (string, bool) {
	baseTrimmed := strings.TrimRight(baseSlash, "/")
	if baseTrimmed == "" {
		baseTrimmed = "/"
	}

	cmpInput := inputSlash
	cmpBase := baseTrimmed
	if caseInsensitive {
		cmpInput = strings.ToLower(cmpInput)
		cmpBase = strings.ToLower(cmpBase)
	}

	if cmpInput == cmpBase {
		return "", true
	}
	prefixWithSlash := cmpBase
	if !strings.HasSuffix(prefixWithSlash, "/") {
		prefixWithSlash += "/"
	}
	if strings.HasPrefix(cmpInput, prefixWithSlash) {
		return inputSlash[len(prefixWithSlash):], true
	}
	return "", false
}

func matchNormalizedPrefix(targetKey, rootKey string) (string, bool) {
	if targetKey == "" || rootKey == "" {
		return "", false
	}
	if targetKey == rootKey {
		return "", true
	}
	prefix := rootKey
	if !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	if strings.HasPrefix(targetKey, prefix) {
		return targetKey[len(prefix):], true
	}
	return "", false
}

func preserveRelativeCase(rawInput, normalizedRel string) string {
	if normalizedRel == "" {
		return ""
	}
	relDepth := len(strings.Split(normalizedRel, "/"))
	rawSlash := strings.ReplaceAll(StripWindowsExtendedPrefix(rawInput), `\`, "/")
	rawSlash = strings.TrimRight(rawSlash, "/")
	rawParts := splitRawSlashSegments(rawSlash)
	// 仅当尾部段不含 "." / ".." 且数量充足时保留用户输入原始大小写。
	if len(rawParts) >= relDepth {
		tail := rawParts[len(rawParts)-relDepth:]
		clean := true
		for _, part := range tail {
			if part == "." || part == ".." || part == "" {
				clean = false
				break
			}
		}
		if clean && strings.EqualFold(strings.Join(tail, "/"), normalizedRel) {
			return strings.Join(tail, "/")
		}
	}
	return normalizedRel
}

func joinRealTargetPath(targetBase string, relSegs []string) string {
	if len(relSegs) == 0 {
		return targetBase
	}
	if IsWindowsStyleAbsPath(targetBase) {
		base := strings.TrimRight(strings.ReplaceAll(targetBase, "/", `\`), `\`)
		if len(base) == 2 && base[1] == ':' {
			base += `\`
		}
		return base + `\` + strings.Join(relSegs, `\`)
	}
	base := strings.TrimRight(targetBase, "/")
	if base == "" {
		return "/" + strings.Join(relSegs, "/")
	}
	return base + "/" + strings.Join(relSegs, "/")
}

func splitRawSlashSegments(raw string) []string {
	replaced := strings.ReplaceAll(raw, `\`, "/")
	parts := strings.Split(replaced, "/")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p == "" {
			continue
		}
		out = append(out, p)
	}
	return out
}

func resolveSymlinksBestEffort(rawPath string) string {
	cleaned := filepath.Clean(rawPath)
	if resolved, err := filepath.EvalSymlinks(cleaned); err == nil {
		return resolved
	}

	// 向上查找最近存在的祖先目录并解析其软链，再拼回尚未存在的尾部子路径。
	var tail []string
	curr := cleaned
	for {
		parent := filepath.Dir(curr)
		if parent == curr {
			return cleaned
		}
		tail = append(tail, filepath.Base(curr))
		curr = parent
		if resolved, err := filepath.EvalSymlinks(curr); err == nil {
			for i, j := 0, len(tail)-1; i < j; i, j = i+1, j-1 {
				tail[i], tail[j] = tail[j], tail[i]
			}
			parts := append([]string{resolved}, tail...)
			return filepath.Join(parts...)
		}
	}
}

func normalizeWindowsPathKey(stripped string) string {
	slash := strings.ReplaceAll(stripped, `\`, "/")
	if strings.HasPrefix(slash, "//") {
		body := strings.TrimLeft(slash, "/")
		cleaned := path.Clean("/" + body)
		cleaned = strings.TrimPrefix(cleaned, "/")
		return strings.ToLower("//" + strings.TrimRight(cleaned, "/"))
	}
	if utility.IsWindowsDrivePath(slash) {
		drive := strings.ToLower(slash[:2])
		rest := ""
		if len(slash) > 2 {
			rest = slash[2:]
		}
		cleaned := path.Clean("/" + rest)
		if cleaned == "/" {
			return drive + "/"
		}
		return drive + strings.ToLower(strings.TrimRight(cleaned, "/"))
	}
	cleaned := path.Clean(slash)
	if cleaned != "/" {
		cleaned = strings.TrimRight(cleaned, "/")
	}
	return strings.ToLower(cleaned)
}

func isValidProjectHash(hash string) bool {
	if len(hash) != contracts.ProjectHashLength {
		return false
	}
	for i := 0; i < len(hash); i++ {
		c := hash[i]
		isHex := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
		if !isHex {
			return false
		}
	}
	return true
}

func isReservedProjectionEntry(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	if lower == "" || lower == "." || lower == ".." ||
		lower == ".agents" ||
		lower == strings.ToLower(projectSnapshotFilename) ||
		strings.HasPrefix(lower, ".tmp-") ||
		strings.HasPrefix(lower, tempCloneStagingPrefix) ||
		strings.HasPrefix(lower, promoteBackupPrefix) {
		return true
	}
	return false
}

// formatTempCloneDisplayPath 将实体 temp_clone 挂载的虚拟路径格式化为干净的 <mount_alias>(/<rel>)?，
// 避免向用户界面或工具回显泄露 ~/.verdor/daemon/p/<hash>/ 内部投影路径（design/0105 §1）。
func formatTempCloneDisplayPath(mountAlias string, relSegs []string) string {
	if len(relSegs) == 0 {
		return mountAlias
	}
	return mountAlias + "/" + strings.Join(relSegs, "/")
}

func isTempCloneRevision(proj *contracts.ProjectRecord, rev *contracts.ProjectMountRevisionRecord) bool {
	if rev == nil {
		return false
	}
	if rev.Action == contracts.MountRevisionActionAttachTempClone {
		return true
	}
	if proj != nil && strings.TrimSpace(proj.ProjectionDir) != "" && strings.TrimSpace(rev.TargetPath) != "" {
		return isPathEqualOrInside(NormalizePathKey(rev.TargetPath), NormalizePathKey(proj.ProjectionDir))
	}
	return false
}

// isPathEqualOrInside 检查 candidate 是否等于或位于 ancestor 内部（按规范化路径键比较）。
func isPathEqualOrInside(candidateKey, ancestorKey string) bool {
	if candidateKey == "" || ancestorKey == "" {
		return false
	}
	if candidateKey == ancestorKey {
		return true
	}
	prefix := ancestorKey
	if !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	return strings.HasPrefix(candidateKey, prefix)
}

// safePathBasename 提取用于结构化错误元数据的安全目录/文件基名，绝不暴露宿主机绝对路径前缀。
func safePathBasename(raw string) string {
	cleaned := strings.TrimSpace(StripWindowsExtendedPrefix(raw))
	if cleaned == "" {
		return ""
	}
	base := strings.TrimSpace(filepath.Base(filepath.Clean(cleaned)))
	if base == "" || base == "." || base == string(filepath.Separator) {
		return cleaned
	}
	return base
}

// ensurePathDirExists 验证物理目录存在、非直接符号链接且为真实目录：
// 不存在返回 PROJECT_PATH_NOT_FOUND（ErrNotFound），直接符号链接返回 PROJECT_PATH_SYMLINK_FORBIDDEN（ErrInvalidArgument），
// 非目录返回 PROJECT_PATH_NOT_DIRECTORY（ErrInvalidArgument）。
func ensurePathDirExists(absPath string) error {
	targetName := safePathBasename(absPath)
	meta := map[string]string{"target_name": targetName}

	linfo, err := os.Lstat(absPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return contracts.WrapCodedError(
				contracts.ErrNotFound,
				contracts.ReasonProjectPathNotFound,
				err,
				fmt.Sprintf("directory %q does not exist", targetName),
				meta,
			).WithViolations(contracts.NewFieldViolation("origin_root_path", contracts.ReasonProjectPathNotFound, meta))
		}
		return fmt.Errorf("stat directory %q: %w", absPath, err)
	}
	if linfo.Mode()&os.ModeSymlink != 0 {
		return contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonProjectPathSymlinkForbidden,
			fmt.Sprintf("symbolic link %q cannot be registered directly", targetName),
			meta,
		).WithViolations(contracts.NewFieldViolation("origin_root_path", contracts.ReasonProjectPathSymlinkForbidden, meta))
	}
	if !linfo.IsDir() {
		return contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonProjectPathNotDirectory,
			fmt.Sprintf("path %q is not a directory", targetName),
			meta,
		).WithViolations(contracts.NewFieldViolation("origin_root_path", contracts.ReasonProjectPathNotDirectory, meta))
	}
	return nil
}
