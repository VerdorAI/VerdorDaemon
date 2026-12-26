package skills

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 四生态只读技能发现、有界自定义目录扫描与审批裁决（design/0087）
// ==============================

const (
	maxCustomDiscoveryDepth = 2
	maxCustomDiscoveryDirs  = 128
	customDiscoveryTimeout  = 1500 * time.Millisecond
)

type cachedProjectSkill struct {
	record        contracts.SkillRecord
	workspaceRoot string
}

type ecosystemDirSpec struct {
	dirName   string
	ecosystem string
}

var workspaceEcosystemDirs = []ecosystemDirSpec{
	{dirName: ".verdor", ecosystem: contracts.OriginEcosystemVerdor},
	{dirName: ".agents", ecosystem: contracts.OriginEcosystemAgents},
	{dirName: ".claude", ecosystem: contracts.OriginEcosystemClaudeCode},
	{dirName: ".codex", ecosystem: contracts.OriginEcosystemCodex},
}

var globalExternalEcosystemDirs = []ecosystemDirSpec{
	{dirName: ".agents", ecosystem: contracts.OriginEcosystemAgents},
	{dirName: ".claude", ecosystem: contracts.OriginEcosystemClaudeCode},
	{dirName: ".codex", ecosystem: contracts.OriginEcosystemCodex},
}

func isEcosystemSkillEnabled(eco string, resolved contracts.ResolvedMarketplaceSettings) bool {
	switch eco {
	case contracts.OriginEcosystemVerdor:
		return true
	case contracts.OriginEcosystemAgents:
		return resolved.Agents.Enabled && resolved.Agents.Skills
	case contracts.OriginEcosystemClaudeCode:
		return resolved.ClaudeCode.Enabled && resolved.ClaudeCode.Skills
	case contracts.OriginEcosystemCodex:
		return resolved.Codex.Enabled && resolved.Codex.Skills
	case contracts.OriginEcosystemCustom:
		return true
	default:
		return true
	}
}

// scanWorkspaceRootSkillsAllEcosystems 按固定顺序（.verdor > .agents > .claude > .codex）扫描工作区四生态技能目录。
// 全程经由 os.OpenRoot 逐级阻断符号链接与重解析点逃逸，且永不执行 scripts/。
func scanWorkspaceRootSkillsAllEcosystems(rootPath, sourceRepoID string) ([]cachedProjectSkill, error) {
	absRoot, err := filepath.Abs(rootPath)
	if err != nil {
		absRoot = filepath.Clean(rootPath)
	}
	exists, isDir, isLink, inspectErr := inspectDirNoLink(absRoot)
	if inspectErr != nil {
		return nil, inspectErr
	}
	if !exists || isLink || !isDir {
		return nil, nil
	}

	wsRoot, err := os.OpenRoot(absRoot)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	defer func() { _ = wsRoot.Close() }()

	out := make([]cachedProjectSkill, 0, 8)
	for _, spec := range workspaceEcosystemDirs {
		skillsRoot, absSkillsDir, ok := openTrustedSubdirRoot(wsRoot, absRoot, spec.dirName, "skills")
		if !ok {
			continue
		}
		readonlyExt := spec.ecosystem != contracts.OriginEcosystemVerdor
		items, scanErr := scanSkillDirEntriesWithRootMeta(
			skillsRoot,
			absSkillsDir,
			contracts.SkillScopeProject,
			sourceRepoID,
			spec.ecosystem,
			contracts.OriginScopeWorkspace,
			readonlyExt,
		)
		_ = skillsRoot.Close()
		if scanErr != nil {
			continue
		}
		for _, item := range items {
			out = append(out, cachedProjectSkill{
				record:        item,
				workspaceRoot: absRoot,
			})
		}
	}
	return out, nil
}

// scanHomeEcosystemSkills 按固定优先级（~/.agents > ~/.claude > ~/.codex）以只读防软链方式扫描宿主全局外部技能目录。
func scanHomeEcosystemSkills(ctx context.Context, homeDir string, resolved contracts.ResolvedMarketplaceSettings) []contracts.SkillRecord {
	trimmedHome := strings.TrimSpace(homeDir)
	if trimmedHome == "" {
		return nil
	}
	absHome, err := filepath.Abs(trimmedHome)
	if err != nil {
		absHome = filepath.Clean(trimmedHome)
	}
	exists, isDir, isLink, inspectErr := inspectDirNoLink(absHome)
	if inspectErr != nil || !exists || isLink || !isDir {
		return nil
	}

	homeRoot, err := os.OpenRoot(absHome)
	if err != nil {
		return nil
	}
	defer func() { _ = homeRoot.Close() }()

	var out []contracts.SkillRecord
	for _, spec := range globalExternalEcosystemDirs {
		if ctx != nil && ctx.Err() != nil {
			break
		}
		if !isEcosystemSkillEnabled(spec.ecosystem, resolved) {
			continue
		}
		skillsRoot, absSkillsDir, ok := openTrustedSubdirRoot(homeRoot, absHome, spec.dirName, "skills")
		if !ok {
			continue
		}
		items, scanErr := scanSkillDirEntriesWithRootMeta(
			skillsRoot,
			absSkillsDir,
			contracts.SkillScopeUser,
			"",
			spec.ecosystem,
			contracts.OriginScopeGlobal,
			true,
		)
		_ = skillsRoot.Close()
		if scanErr != nil {
			continue
		}
		out = append(out, items...)
	}
	return out
}

// scanCustomDiscoveryDirSkills 对单个自定义附加扫描目录执行有界浅层只读扫描：
// 经 os.OpenRoot 打开，严格限制 maxDepth <= 2、maxDirs <= 128、单目录超时 <= 1500ms，
// 跳过隐藏目录/.git/node_modules 与全部符号链接/重解析点。
func scanCustomDiscoveryDirSkills(ctx context.Context, customDir string) []contracts.SkillRecord {
	trimmed := strings.TrimSpace(customDir)
	if trimmed == "" {
		return nil
	}
	absDir, err := filepath.Abs(trimmed)
	if err != nil {
		absDir = filepath.Clean(trimmed)
	}
	exists, isDir, isLink, inspectErr := inspectDirNoLink(absDir)
	if inspectErr != nil || !exists || isLink || !isDir {
		return nil
	}

	baseCtx := ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	scanCtx, cancel := context.WithTimeout(baseCtx, customDiscoveryTimeout)
	defer cancel()

	root, err := os.OpenRoot(absDir)
	if err != nil {
		return nil
	}
	defer func() { _ = root.Close() }()

	var (
		out         []contracts.SkillRecord
		dirsVisited int
	)

	var walk func(parentRoot *os.Root, parentAbs string, depth int)
	walk = func(parentRoot *os.Root, parentAbs string, depth int) {
		if depth > maxCustomDiscoveryDepth || dirsVisited >= maxCustomDiscoveryDirs || scanCtx.Err() != nil {
			return
		}
		dirFile, openErr := parentRoot.Open(".")
		if openErr != nil {
			return
		}
		entries, readErr := dirFile.ReadDir(-1)
		_ = dirFile.Close()
		if readErr != nil {
			return
		}

		sort.Slice(entries, func(i, j int) bool {
			return entries[i].Name() < entries[j].Name()
		})

		for _, entry := range entries {
			if dirsVisited >= maxCustomDiscoveryDirs || scanCtx.Err() != nil {
				return
			}
			name := entry.Name()
			if shouldSkipCustomSubdir(name) {
				continue
			}
			linfo, lerr := parentRoot.Lstat(name)
			if lerr != nil || linfo.Mode()&os.ModeSymlink != 0 || !linfo.IsDir() {
				continue
			}
			childAbs := filepath.Join(parentAbs, name)
			if ex, d, lnk, iErr := inspectDirNoLink(childAbs); iErr != nil || !ex || !d || lnk {
				continue
			}
			childRoot, childErr := parentRoot.OpenRoot(name)
			if childErr != nil {
				continue
			}
			dirsVisited++

			if hasRegularSkillDoc(childRoot) {
				if ValidateSkillName(name) == nil {
					if rec, ok := buildSkillRecordFromRoot(
						childRoot,
						childAbs,
						parentAbs,
						name,
						contracts.SkillScopeUser,
						"",
						contracts.OriginEcosystemCustom,
						contracts.OriginScopeGlobal,
						true,
					); ok {
						out = append(out, rec)
					}
				}
				_ = childRoot.Close()
				continue
			}

			if depth < maxCustomDiscoveryDepth {
				walk(childRoot, childAbs, depth+1)
			}
			_ = childRoot.Close()
		}
	}

	walk(root, absDir, 1)
	return out
}

func shouldSkipCustomSubdir(name string) bool {
	if name == "" || name == "." || name == ".." {
		return true
	}
	if strings.HasPrefix(name, ".") {
		return true
	}
	if name == "node_modules" {
		return true
	}
	return false
}

func hasRegularSkillDoc(root *os.Root) bool {
	info, err := root.Lstat(skillDocFilename)
	if err != nil {
		return false
	}
	return info.Mode()&os.ModeSymlink == 0 && info.Mode().IsRegular()
}

// buildSkillOriginKey 为只读外部技能生成稳定的 SQLite external_discovery_overrides 主键。
func buildSkillOriginKey(eco, originScope, skillName string) string {
	if originScope == contracts.OriginScopeWorkspace {
		return "skill:workspace:" + eco + ":" + skillName
	}
	return "skill:" + eco + ":" + skillName
}

// evaluateSkillDiscoveryApproval 依据应用市场设置与 SQLite v36 外部发现决策覆写表裁决技能最终状态。
func evaluateSkillDiscoveryApproval(
	ctx context.Context,
	rec *contracts.SkillRecord,
	wsOverrideKey string,
	fallbackWSRoot string,
	resolved contracts.ResolvedMarketplaceSettings,
	store contracts.ExternalDiscoveryOverrideStore,
) {
	if rec == nil {
		return
	}
	if strings.TrimSpace(rec.OriginEcosystem) == "" {
		rec.OriginEcosystem = contracts.OriginEcosystemVerdor
	}
	if strings.TrimSpace(rec.OriginScope) == "" {
		rec.OriginScope = contracts.OriginScopeGlobal
	}

	// Verdor 自管/内置技能或非只读外部技能直接放行。
	if !rec.ReadonlyExternal || rec.OriginEcosystem == contracts.OriginEcosystemVerdor {
		rec.ReadonlyExternal = false
		rec.DiscoveryApprovalState = contracts.DiscoveryApprovalActive
		rec.Enabled = true
		return
	}

	if strings.TrimSpace(rec.OriginKey) == "" {
		rec.OriginKey = buildSkillOriginKey(rec.OriginEcosystem, rec.OriginScope, rec.Name)
	}

	ov := lookupSkillOverride(ctx, store, rec.OriginScope, wsOverrideKey, fallbackWSRoot, rec.OriginKey)

	// 用户显式停用恒为 fail-closed，优先级最高且绝不修改原目录文件。
	if ov != nil && !ov.Enabled {
		rec.DiscoveryApprovalState = contracts.DiscoveryApprovalDisabledByUser
		rec.Enabled = false
		return
	}

	approvedMatch := ov != nil &&
		ov.Enabled &&
		ov.Approved &&
		strings.TrimSpace(ov.SourceSHA256) != "" &&
		ov.SourceSHA256 == rec.SourceSHA256

	if rec.OriginScope == contracts.OriginScopeWorkspace {
		if resolved.DiscoveryTrustMode == contracts.DiscoveryTrustModeManualAll {
			if approvedMatch {
				rec.DiscoveryApprovalState = contracts.DiscoveryApprovalActive
				rec.Enabled = true
			} else {
				rec.DiscoveryApprovalState = contracts.DiscoveryApprovalNeedsApproval
				rec.Enabled = false
			}
			return
		}
		// 工作区纯声明式 SKILL.md 在 safe_auto 下自动启用。
		rec.DiscoveryApprovalState = contracts.DiscoveryApprovalActive
		rec.Enabled = true
		return
	}

	// 全局外部只读 SKILL.md 裁决矩阵。
	if !resolved.AutoUseGlobal {
		if approvedMatch {
			rec.DiscoveryApprovalState = contracts.DiscoveryApprovalActive
			rec.Enabled = true
		} else {
			rec.DiscoveryApprovalState = contracts.DiscoveryApprovalDiscovered
			rec.Enabled = false
		}
		return
	}
	if resolved.DiscoveryTrustMode == contracts.DiscoveryTrustModeManualAll {
		if approvedMatch {
			rec.DiscoveryApprovalState = contracts.DiscoveryApprovalActive
			rec.Enabled = true
		} else {
			rec.DiscoveryApprovalState = contracts.DiscoveryApprovalNeedsApproval
			rec.Enabled = false
		}
		return
	}
	rec.DiscoveryApprovalState = contracts.DiscoveryApprovalActive
	rec.Enabled = true
}

func lookupSkillOverride(
	ctx context.Context,
	store contracts.ExternalDiscoveryOverrideStore,
	originScope, wsOverrideKey, fallbackWSRoot, originKey string,
) *contracts.ExternalDiscoveryOverride {
	if store == nil || strings.TrimSpace(originKey) == "" {
		return nil
	}
	if originScope != contracts.OriginScopeWorkspace {
		ov, err := store.GetExternalDiscoveryOverride(ctx, "", originKey)
		if err != nil {
			return nil
		}
		return ov
	}

	tried := make(map[string]struct{}, 3)
	tryWS := func(raw string) *contracts.ExternalDiscoveryOverride {
		clean := filepath.Clean(strings.TrimSpace(raw))
		if clean == "" || clean == "." {
			return nil
		}
		if _, dup := tried[clean]; dup {
			return nil
		}
		tried[clean] = struct{}{}
		ov, err := store.GetExternalDiscoveryOverride(ctx, clean, originKey)
		if err == nil && ov != nil {
			return ov
		}
		return nil
	}

	if ov := tryWS(wsOverrideKey); ov != nil {
		return ov
	}
	if evalWS, err := filepath.EvalSymlinks(wsOverrideKey); err == nil {
		if ov := tryWS(evalWS); ov != nil {
			return ov
		}
	}
	if strings.TrimSpace(fallbackWSRoot) != "" {
		if ov := tryWS(fallbackWSRoot); ov != nil {
			return ov
		}
		if evalFB, err := filepath.EvalSymlinks(fallbackWSRoot); err == nil {
			if ov := tryWS(evalFB); ov != nil {
				return ov
			}
		}
	}
	return nil
}

func appendShadowedEcosystem(winner *contracts.SkillRecord, shadowedEco string) {
	if winner == nil {
		return
	}
	eco := strings.TrimSpace(shadowedEco)
	if eco == "" || eco == winner.OriginEcosystem {
		return
	}
	for _, existing := range winner.ShadowedEcosystems {
		if existing == eco {
			return
		}
	}
	winner.ShadowedEcosystems = append(winner.ShadowedEcosystems, eco)
}

func filterSuppressedEcosystemSkills(items []contracts.SkillRecord, suppressedEco string) []contracts.SkillRecord {
	sup := strings.ToLower(strings.TrimSpace(suppressedEco))
	if sup == "" {
		return items
	}
	out := make([]contracts.SkillRecord, 0, len(items))
	for _, rec := range items {
		if rec.ReadonlyExternal && strings.EqualFold(strings.TrimSpace(rec.OriginEcosystem), sup) {
			continue
		}
		out = append(out, rec)
	}
	return out
}

// pathsPointToSameRealTarget 判断两个路径是否最终指向同一实体文件或目录（用于单仓直挂防重复投射软链）。
func pathsPointToSameRealTarget(a, b string) bool {
	ca, cb := filepath.Clean(a), filepath.Clean(b)
	if ca == cb {
		return true
	}
	ra, errA := filepath.EvalSymlinks(ca)
	rb, errB := filepath.EvalSymlinks(cb)
	if errA == nil && errB == nil && filepath.Clean(ra) == filepath.Clean(rb) {
		return true
	}
	sa, errSA := os.Stat(ca)
	sb, errSB := os.Stat(cb)
	if errSA == nil && errSB == nil && os.SameFile(sa, sb) {
		return true
	}
	return false
}
