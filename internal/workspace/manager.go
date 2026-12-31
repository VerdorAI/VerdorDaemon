package workspace

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/git-pkgs/gitignore"
	"google.golang.org/protobuf/proto"
)

var _ contracts.WorkspaceManager = (*Manager)(nil)
var _ contracts.TempCloneWorkspaceOps = (*Manager)(nil)

// ==============================
// 导出配置选项与工作区管理器
// ==============================

// Option 用于配置工作区 [Manager] 的构造行为。
type Option func(*Manager)

// WithDaemonDir 覆盖用于发现用户级技能的默认目录（默认使用 ~/.verdor/daemon）。
func WithDaemonDir(dir string) Option {
	return func(m *Manager) {
		m.daemonDir = strings.TrimSpace(dir)
	}
}

// WithHomeDir 覆盖用于扫描与导入本机用户技能的主目录（默认动态解析 os.UserHomeDir）。
func WithHomeDir(dir string) Option {
	return func(m *Manager) {
		m.homeDir = strings.TrimSpace(dir)
	}
}

// WithProjectManager 注入虚拟项目管理器，用于将位于投影目录 p/<hash>/ 内的路径解析至已授权活跃挂载的真实物理根。
func WithProjectManager(pm contracts.ProjectManager) Option {
	return func(m *Manager) {
		m.projects = pm
	}
}

// Manager 实现 [contracts.WorkspaceManager] 契约，负责路径边界校验、
// @mention 路径补全、Git 与 Worktree 管理、文件读取、目录监听及 SKILL.md 技能扫描。
type Manager struct {
	watches         watchState               // 活跃目录监听与通知发布状态
	diffCallbacks   diffCallbackCoordinator  // 异步文件级 Diff 变更回调合并与构帧协调器（BUG 0127）
	gitCache        gitCache                 // Git 状态与 Worktree 单飞合并及后台异步预热缓存
	ignoreCache     ignoreMatcherCache       // 目录 .gitignore 编译结果轻量指纹缓存
	gitWrites       sync.Mutex               // 串行执行 Git 写操作及其状态读取
	fileWrites      keyedWriteLocks          // 按规范化物理目标路径串行化文件原子写回的进程内互斥锁表
	daemonDir       string                   // 用户级技能扫描根路径（为空时默认回退至 ~/.verdor/daemon）
	homeDir         string                   // 可选用户主目录覆盖项（为空时回退至 os.UserHomeDir）
	pmMu            sync.RWMutex             // 保护虚拟项目管理器的并发读取与动态替换
	projects        contracts.ProjectManager // 可选虚拟项目管理器（用于独立真根 os.OpenRoot 鉴权）
	localMutationMu sync.RWMutex             // 保护本地写操作统一变更钩子的并发读取与替换
	onLocalMutation func(repoRoot string)    // 本地 Git/文件写操作或检查点还原成功后的统一通知钩子（design/0098）
	cloneSemMu      sync.Mutex               // 保护远端临时克隆并发信号量的惰性初始化
	cloneSem        chan struct{}            // 限制远端临时克隆并发数的信号量（默认容量 2，design/0105）
}

// SetLocalMutationHook 注册本地 Git 写操作（暂存/丢弃/提交）、文件保存或检查点还原成功后的统一回调，
// 供上层即时触发会话编辑差异核销（零防抖，design/0098 §5.4）。
func (m *Manager) SetLocalMutationHook(fn func(repoRoot string)) {
	if m == nil {
		return
	}
	m.localMutationMu.Lock()
	m.onLocalMutation = fn
	m.localMutationMu.Unlock()
}

func (m *Manager) notifyLocalMutation(roots ...string) {
	if m == nil || len(roots) == 0 {
		return
	}
	m.localMutationMu.RLock()
	fn := m.onLocalMutation
	m.localMutationMu.RUnlock()
	if fn == nil {
		return
	}
	for _, r := range roots {
		trimmed := strings.TrimSpace(r)
		if trimmed != "" {
			fn(trimmed)
		}
	}
}

// SetProjectManager 在运行时动态挂载或替换虚拟项目管理器。
func (m *Manager) SetProjectManager(pm contracts.ProjectManager) {
	m.pmMu.Lock()
	m.projects = pm
	m.pmMu.Unlock()
}

// NotifyExternalGitChange 在宿主侧直接还原工作区文件检查点后即时触发 Git 状态缓存失效与异步预热（design/0043）。
// 仅对存在活跃健康监听的工作区执行后台预热，避免对未监听或非 Git 目录盲目发起 git 子进程。
func (m *Manager) NotifyExternalGitChange(roots ...string) {
	if m == nil {
		return
	}
	for _, raw := range roots {
		clean, ok := normalizeRealDirectory(raw)
		if !ok {
			continue
		}
		m.gitCache.invalidate(clean)
		if m.isRootWatched(clean) {
			m.gitCache.triggerWarmAsync(clean, true, func(ctx context.Context) (*corev1.GetGitStatusResponse, error) {
				return m.computeGitStatus(ctx, clean)
			})
		}
		m.NotifyDiffChanged(WorkspaceDiffChangeEvent{
			WorkspaceRoot:  clean,
			GitChanged:     true,
			GitMetaChanged: true,
		})
		m.notifyLocalMutation(clean)
	}
}

func (m *Manager) projectManager() contracts.ProjectManager {
	m.pmMu.RLock()
	defer m.pmMu.RUnlock()
	return m.projects
}

// NewManager 创建一个工作区 [Manager] 实例。
//
// 未通过 [WithDaemonDir] 显式指定目录时，默认解析当前用户主目录下的 ~/.verdor/daemon。
func NewManager(opts ...Option) *Manager {
	m := &Manager{
		cloneSem: make(chan struct{}, defaultTempCloneConcurrency),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(m)
		}
	}
	if m.daemonDir == "" {
		if vh := strings.TrimSpace(os.Getenv("VERDOR_HOME")); vh != "" && filepath.IsAbs(vh) {
			m.daemonDir = filepath.Join(filepath.Clean(vh), "daemon")
		} else if home, err := os.UserHomeDir(); err == nil && home != "" {
			m.daemonDir = filepath.Join(home, ".verdor", "daemon")
		}
	}
	m.watches.onGitChanged = func(root string, gitMetaChanged bool) {
		m.gitCache.triggerWarmAsync(root, gitMetaChanged, func(ctx context.Context) (*corev1.GetGitStatusResponse, error) {
			return m.computeGitStatus(ctx, root)
		})
	}
	m.watches.onDiffChanged = func(ev WorkspaceDiffChangeEvent) {
		m.NotifyDiffChanged(ev)
	}
	m.watches.onRootUnwatched = func(root string) {
		m.gitCache.evictRoot(root)
		m.ignoreCache.evictRoot(root)
		m.diffCallbacks.evictRoot(root)
	}
	return m
}

// ValidateRoot 验证 workspaceRoot 是否为已存在的绝对目录，并返回经符号链接解析后的规范化路径。
//
// 若配置了 [contracts.ProjectManager] 且 workspaceRoot 位于虚拟项目投影目录（p/<hash>/）下，
// 将先经由 ResolveAuthorizedMountPath 校验活跃挂载并映射至目标真实根，严禁对外层投影父目录直接放行。
// 当路径为空或非绝对路径时返回 [contracts.ErrInvalidArgument]；当目标不存在时返回
// [contracts.ErrNotFound]；当目标存在但不是目录时返回 [contracts.ErrInvalidArgument]。
func (m *Manager) ValidateRoot(ctx context.Context, workspaceRoot string) (string, error) {
	realRoot, rel, _, err := m.resolveAuthorizedTarget(ctx, workspaceRoot, "", true)
	if err != nil {
		return "", err
	}
	if rel == "." || rel == "" {
		return realRoot, nil
	}
	// 当虚拟路径携带仓内子路径时，经 Go 1.25 os.OpenRoot 校验子目录严格位于已授权真根内，阻断仓内软链逃逸。
	rootFS, err := os.OpenRoot(realRoot)
	if err != nil {
		return "", workspacePathError(err)
	}
	defer rootFS.Close()
	info, err := rootFS.Stat(rel)
	if err != nil {
		return "", workspacePathError(err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("%w: workspace_root %q is not a directory", contracts.ErrInvalidArgument, workspaceRoot)
	}
	subPath := filepath.Join(realRoot, filepath.FromSlash(rel))
	resolvedSub, err := m.validatePhysicalRoot(subPath)
	if err != nil {
		return "", err
	}
	if !utility.IsPathWithinBase(resolvedSub, realRoot) {
		return "", fmt.Errorf("%w: workspace_root %q escapes authorized mount root", os.ErrPermission, workspaceRoot)
	}
	return resolvedSub, nil
}

func (m *Manager) validatePhysicalRoot(workspaceRoot string) (string, error) {
	trimmed := strings.TrimSpace(workspaceRoot)
	if trimmed == "" {
		return "", fmt.Errorf("%w: workspace_root is required", contracts.ErrInvalidArgument)
	}
	if !filepath.IsAbs(trimmed) {
		return "", fmt.Errorf("%w: workspace_root %q must be an absolute path", contracts.ErrInvalidArgument, trimmed)
	}
	cleaned := filepath.Clean(trimmed)
	resolved, err := filepath.EvalSymlinks(cleaned)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("%w: workspace_root %q does not exist", contracts.ErrNotFound, cleaned)
		}
		if errors.Is(err, os.ErrPermission) {
			return "", err
		}
		return "", fmt.Errorf("%w: resolve workspace_root %q: %v", contracts.ErrInvalidArgument, cleaned, err)
	}
	info, err := os.Stat(resolved)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("%w: workspace_root %q does not exist", contracts.ErrNotFound, resolved)
		}
		return "", fmt.Errorf("stat workspace_root %q: %w", resolved, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("%w: workspace_root %q is not a directory", contracts.ErrInvalidArgument, resolved)
	}
	return resolved, nil
}

// resolveAuthorizedTarget 在启用虚拟项目管理器时校验投影目录路径，并将请求映射至已授权活跃挂载的真实根与仓内相对路径。
// 对任何越权、跨仓或未授权投影父目录访问直接返回错误，绝不对外层 p/<hash>/ 盲目开 os.OpenRoot。
func (m *Manager) resolveAuthorizedTarget(
	ctx context.Context,
	workspaceRoot string,
	relativePath string,
	allowRoot bool,
) (realRoot, resolvedRel, mountPrefix string, err error) {
	if ctx != nil {
		if err = ctx.Err(); err != nil {
			return "", "", "", err
		}
	}
	rel, err := workspacePath(relativePath, allowRoot)
	if err != nil {
		return "", "", "", err
	}
	trimmedWS := strings.TrimSpace(workspaceRoot)
	if trimmedWS == "" {
		return "", "", "", fmt.Errorf("%w: workspace_root is required", contracts.ErrInvalidArgument)
	}
	if !filepath.IsAbs(trimmedWS) {
		return "", "", "", fmt.Errorf("%w: workspace_root %q must be an absolute path", contracts.ErrInvalidArgument, trimmedWS)
	}
	// 严禁在 workspaceRoot 中混入 `..` 段以企图从虚拟挂载目录逃逸至父投影目录或宿主机其他位置。
	if utility.HasParentSegment(trimmedWS) {
		return "", "", "", fmt.Errorf("%w: workspace_root %q contains parent directory traversal", os.ErrPermission, trimmedWS)
	}

	pm := m.projectManager()
	cleanedWS := filepath.Clean(trimmedWS)
	isProjPath := m.isProjectionDirPath(cleanedWS)
	if pm != nil && isProjPath {
		if rel != "." {
			combined := filepath.Join(cleanedWS, filepath.FromSlash(rel))
			_, mount, mountRel, perr := pm.ResolveAuthorizedMountPath(ctx, combined)
			if perr == nil && mount != nil {
				targetRoot, verr := m.validateActiveMountRoot(mount)
				if verr != nil {
					return "", "", "", verr
				}
				normRel, rerr := normalizeMountRelPath(mountRel, allowRoot)
				if rerr != nil {
					return "", "", "", rerr
				}
				prefix := ""
				if mount.MountAlias != "" && (rel == mount.MountAlias || strings.HasPrefix(rel, mount.MountAlias+"/")) {
					if _, wsMount, _, wsErr := pm.ResolveAuthorizedMountPath(ctx, cleanedWS); wsErr != nil || wsMount == nil {
						prefix = mount.MountAlias
					}
				}
				return targetRoot, normRel, prefix, nil
			}
			if perr != nil && !errors.Is(perr, contracts.ErrNotFound) {
				return "", "", "", perr
			}
		}

		_, mount, mountRel, perr := pm.ResolveAuthorizedMountPath(ctx, cleanedWS)
		if perr == nil && mount != nil {
			targetRoot, verr := m.validateActiveMountRoot(mount)
			if verr != nil {
				return "", "", "", verr
			}
			baseRel := strings.Trim(filepath.ToSlash(strings.TrimSpace(mountRel)), "/")
			joined := rel
			if baseRel != "" && baseRel != "." {
				if rel == "." {
					joined = baseRel
				} else {
					joined = path.Join(baseRel, rel)
				}
			}
			normRel, rerr := workspacePath(joined, allowRoot)
			if rerr != nil {
				return "", "", "", rerr
			}
			return targetRoot, normRel, "", nil
		}
		if perr != nil && !errors.Is(perr, contracts.ErrNotFound) {
			return "", "", "", perr
		}

		return "", "", "", fmt.Errorf("%w: virtual project path %q requires an authorized active mount", os.ErrPermission, cleanedWS)
	}

	resolved, err := m.validatePhysicalRoot(trimmedWS)
	if err != nil {
		return "", "", "", err
	}
	return resolved, rel, "", nil
}

func (m *Manager) validateActiveMountRoot(mount *contracts.ProjectMountRecord) (string, error) {
	if mount == nil {
		return "", fmt.Errorf("%w: authorized mount is missing", os.ErrPermission)
	}
	if mount.Status != "" && mount.Status != contracts.MountStatusActive {
		return "", fmt.Errorf("%w: project mount %q is %s", contracts.ErrPreconditionFailed, mount.MountAlias, mount.Status)
	}
	if strings.TrimSpace(mount.ActiveTargetPath) == "" {
		return "", fmt.Errorf("%w: project mount %q has empty active_target_path", contracts.ErrPreconditionFailed, mount.MountAlias)
	}
	return m.validatePhysicalRoot(mount.ActiveTargetPath)
}

func normalizeMountRelPath(mountRel string, allowRoot bool) (string, error) {
	trimmed := strings.Trim(filepath.ToSlash(strings.TrimSpace(mountRel)), "/")
	if trimmed == "" || trimmed == "." {
		if allowRoot {
			return ".", nil
		}
		return "", fmt.Errorf("%w: path points to mount root instead of a file", contracts.ErrInvalidArgument)
	}
	return workspacePath(trimmed, allowRoot)
}

func (m *Manager) isProjectionDirPath(cleanedPath string) bool {
	if cleanedPath == "" {
		return false
	}
	if m.daemonDir != "" {
		projBase := filepath.Clean(filepath.Join(m.daemonDir, "p"))
		if utility.IsPathWithinBase(cleanedPath, projBase) {
			return true
		}
		if resolvedBase, err := filepath.EvalSymlinks(projBase); err == nil {
			if utility.IsPathWithinBase(cleanedPath, resolvedBase) {
				return true
			}
			// 仅对父目录求 EvalSymlinks，避免追随叶子挂载软链（如 p/<hash>/repo-a -> realRepo）而误判逃出投影根。
			if resolvedParent, perr := filepath.EvalSymlinks(filepath.Dir(cleanedPath)); perr == nil {
				if utility.IsPathWithinBase(resolvedParent, resolvedBase) {
					return true
				}
			}
			if resolvedCand, cerr := filepath.EvalSymlinks(cleanedPath); cerr == nil {
				if utility.IsPathWithinBase(resolvedCand, resolvedBase) {
					return true
				}
			}
		}
	}
	return false
}

// CompleteMention 在深度与非忽略条目预算内以广度优先（BFS）遍历工作区可见文件，返回按匹配度排序的 @mention 候选路径。
//
// 当 limit 为 0 时默认返回 50 条，上限为 500 条；遍历通过 Go 1.26 os.OpenRoot 守住工作区物理边界，
// 复用 .gitignore / .git/info/exclude 与内置噪声目录规则提前剪枝，对仓内合法软链目录保持与
// [Manager.ListDirectory] 一致的可见性（同时阻断仓外逃逸与循环软链），并忽略单个不可读条目。
// 若 ctx 被取消则提前返回 ctx.Err()。
func (m *Manager) CompleteMention(ctx context.Context, workspaceRoot, query string, limit uint32) ([]*corev1.MentionCandidate, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rootPath, err := m.ValidateRoot(ctx, workspaceRoot)
	if err != nil {
		return nil, err
	}

	if limit == 0 {
		limit = defaultMentionLimit
	} else if limit > maxMentionLimit {
		limit = maxMentionLimit
	}

	rootFS, err := os.OpenRoot(rootPath)
	if err != nil {
		return nil, workspacePathError(err)
	}
	defer rootFS.Close()

	rootMatcher, err := m.directoryIgnoreMatcherCached(rootFS, ".")
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		rootMatcher = gitignore.New("")
	}

	normQuery := normalizeMentionText(strings.TrimPrefix(strings.TrimSpace(query), "@"))
	candidates, err := m.walkMentionBFS(ctx, rootFS, rootPath, rootMatcher, normQuery, maxWalkEntries)
	if err != nil {
		return nil, err
	}

	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].Score != candidates[j].Score {
			return candidates[i].Score > candidates[j].Score
		}
		ri := utf8.RuneCountInString(candidates[i].Path)
		rj := utf8.RuneCountInString(candidates[j].Path)
		if ri != rj {
			return ri < rj
		}
		return candidates[i].Path < candidates[j].Path
	})

	if uint32(len(candidates)) > limit {
		candidates = candidates[:limit]
	}
	return candidates, nil
}

type mentionBFSNode struct {
	relDir           string
	canonicalDir     string
	depth            int
	matcher          *gitignore.Matcher
	symlinkAncestors []string
}

func (m *Manager) walkMentionBFS(
	ctx context.Context,
	rootFS *os.Root,
	rootPath string,
	rootMatcher *gitignore.Matcher,
	normQuery string,
	entryBudget int,
) ([]*corev1.MentionCandidate, error) {
	queue := []mentionBFSNode{{
		relDir:       ".",
		canonicalDir: rootPath,
		depth:        0,
		matcher:      rootMatcher,
	}}
	visitedSymlinkTargets := make(map[string]struct{})
	var (
		candidates []*corev1.MentionCandidate
		scanned    int
	)

	for len(queue) > 0 && scanned < entryBudget {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		node := queue[0]
		queue = queue[1:]

		entries, err := readWorkspaceDirectory(rootFS, node.relDir)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			// 跳过单个不可读目录，避免阻塞其余工作区文件补全。
			continue
		}
		sort.Slice(entries, func(i, j int) bool {
			return entries[i].Name() < entries[j].Name()
		})

		entryDepth := node.depth + 1
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			name := entry.Name()
			if !utf8.ValidString(name) {
				continue
			}

			childRel := name
			if node.relDir != "." {
				childRel = node.relDir + "/" + name
			}

			info, lstatErr := rootFS.Lstat(childRel)
			if lstatErr != nil {
				continue
			}

			isSymlink := info.Mode()&os.ModeSymlink != 0
			isDir := info.IsDir()
			var childCanonical string
			if isSymlink {
				// 通过 os.Root.Stat 校验软链目标严格位于授权工作区根内，自动过滤悬空或越界逃逸软链（incidents/0001）。
				targetInfo, statErr := rootFS.Stat(childRel)
				if statErr != nil {
					continue
				}
				isDir = targetInfo.IsDir()
				if isDir {
					realTarget, evalErr := filepath.EvalSymlinks(filepath.Join(node.canonicalDir, name))
					if evalErr != nil || !utility.IsPathWithinBase(realTarget, rootPath) {
						continue
					}
					childCanonical = realTarget
				}
			} else if isDir {
				childCanonical = filepath.Join(node.canonicalDir, name)
			}

			if isMentionEntryIgnored(node.matcher, childRel, name, isDir) {
				continue
			}

			scanned++
			if scanned > entryBudget {
				return candidates, nil
			}

			if score, matched := scoreMentionPath(childRel, name, normQuery, isDir); matched {
				kind := "file"
				if isDir {
					kind = "dir"
				}
				candidates = append(candidates, &corev1.MentionCandidate{
					Path:  childRel,
					Kind:  kind,
					Label: name,
					Score: score,
				})
			}

			if !isDir || entryDepth >= maxWalkDepth {
				continue
			}

			nextAncestors := node.symlinkAncestors
			if isSymlink {
				if isSymlinkCycle(childCanonical, rootPath, node.canonicalDir, node.symlinkAncestors) {
					continue
				}
				if _, seen := visitedSymlinkTargets[childCanonical]; seen {
					continue
				}
				visitedSymlinkTargets[childCanonical] = struct{}{}
				nextAncestors = append(append([]string(nil), node.symlinkAncestors...), node.canonicalDir, childCanonical)
			}

			childMatcher := node.matcher
			if hasRegularGitignore(rootFS, childRel) {
				if loaded, loadErr := m.directoryIgnoreMatcherCached(rootFS, childRel); loadErr == nil {
					childMatcher = loaded
				}
			}

			queue = append(queue, mentionBFSNode{
				relDir:           childRel,
				canonicalDir:     childCanonical,
				depth:            entryDepth,
				matcher:          childMatcher,
				symlinkAncestors: nextAncestors,
			})
		}
	}
	return candidates, nil
}

func isMentionEntryIgnored(matcher *gitignore.Matcher, slashRel, name string, isDir bool) bool {
	if name == ".git" {
		return true
	}
	if isDir {
		if _, skip := skippedDirs[name]; skip {
			return true
		}
	}
	return matcher != nil && matcher.MatchPath(slashRel, isDir)
}

func hasRegularGitignore(rootFS *os.Root, relDir string) bool {
	giRel := path.Join(relDir, ".gitignore")
	info, err := rootFS.Lstat(giRel)
	return err == nil && info.Mode().IsRegular() && info.Size() <= maxIgnoreFileBytes
}

func isSymlinkCycle(targetReal, rootPath, currentCanonical string, symlinkAncestors []string) bool {
	if targetReal == "" || targetReal == rootPath {
		return true
	}
	if utility.IsPathWithinBase(currentCanonical, targetReal) {
		return true
	}
	for _, anc := range symlinkAncestors {
		if utility.IsPathWithinBase(anc, targetReal) || targetReal == anc {
			return true
		}
	}
	return false
}

// ListSkills 扫描用户级（~/.verdor/daemon/skills/）与项目级（<workspace>/.verdor/skills/）
// 目录中的 SKILL.md 定义，按项目级优先于用户级、再按名称与路径升序返回列表。
//
// 当 workspaceRoot 为空或仅空白时仅扫描用户级技能目录；若提供了非空路径则会先调用
// [Manager.ValidateRoot] 校验目录合法性。
func (m *Manager) ListSkills(ctx context.Context, workspaceRoot string) ([]*corev1.SkillInfo, error) {
	var skills []*corev1.SkillInfo

	seenUser := make(map[string]struct{})
	if m.daemonDir != "" {
		userSkillsDir := filepath.Join(m.daemonDir, "skills")
		userSkills, err := scanSkillsDir(ctx, userSkillsDir, "user")
		if err != nil {
			return nil, err
		}
		for _, sk := range userSkills {
			seenUser[sk.GetName()] = struct{}{}
			skills = append(skills, sk)
		}
	}
	if m.homeDir != "" {
		agentsSkillsDir := filepath.Join(m.homeDir, ".agents", "skills")
		agentsSkills, err := scanSkillsDir(ctx, agentsSkillsDir, "user")
		if err != nil {
			return nil, err
		}
		for _, sk := range agentsSkills {
			if _, dup := seenUser[sk.GetName()]; dup {
				continue
			}
			seenUser[sk.GetName()] = struct{}{}
			skills = append(skills, sk)
		}
	}

	if strings.TrimSpace(workspaceRoot) != "" {
		root, err := m.ValidateRoot(ctx, workspaceRoot)
		if err != nil {
			return nil, err
		}
		projectSkillsDir := filepath.Join(root, ".verdor", "skills")
		projectSkills, err := scanSkillsDir(ctx, projectSkillsDir, "project")
		if err != nil {
			return nil, err
		}
		skills = append(skills, projectSkills...)
	}

	sort.Slice(skills, func(i, j int) bool {
		if skills[i].Scope != skills[j].Scope {
			// "project" 字典序小于 "user"，使项目级技能始终排在用户级之前。
			return skills[i].Scope < skills[j].Scope
		}
		if skills[i].Name != skills[j].Name {
			return skills[i].Name < skills[j].Name
		}
		return skills[i].Path < skills[j].Path
	})

	return skills, nil
}

// ==============================
// 私有扫描阈值、评分与技能解析辅助
// ==============================

// 路径遍历与 @mention 补全的资源上限常量。
const (
	defaultMentionLimit = 50     // 未显式指定 limit 时的默认返回候选数
	maxMentionLimit     = 500    // 单次 @mention 补全允许返回的最大候选数
	maxWalkDepth        = 12     // 工作区目录树的最大遍历深度
	maxWalkEntries      = 100000 // 单次广度优先遍历允许扫描的最大非忽略条目数（BUG 0173）
)

// skippedDirs 列出在 @mention 遍历时直接剪枝的高噪声依赖与构建输出目录。
var skippedDirs = map[string]struct{}{
	".git":         {},
	"node_modules": {},
	"target":       {},
	"dist":         {},
	"build":        {},
	".next":        {},
	".nuxt":        {},
	"vendor":       {},
	".venv":        {},
	"venv":         {},
	"__pycache__":  {},
	".idea":        {},
	".vscode":      {},
	".gradle":      {},
	".cache":       {},
}

func normalizeMentionText(s string) string {
	return strings.ToLower(strings.ReplaceAll(s, "\\", "/"))
}

func scoreMentionPath(slashRel, baseName, normQuery string, isDir bool) (float64, bool) {
	if normQuery == "" {
		depth := strings.Count(slashRel, "/")
		score := 100.0 - float64(depth*5)
		if isDir {
			score -= 2.0
		}
		if score < 1.0 {
			score = 1.0
		}
		return score, true
	}

	lowRel := normalizeMentionText(slashRel)
	lowBase := normalizeMentionText(baseName)
	queryRunes := utf8.RuneCountInString(normQuery)

	switch {
	case lowBase == normQuery || lowRel == normQuery:
		return 100.0, true
	case strings.HasPrefix(lowBase, normQuery):
		return 90.0 - float64(utf8.RuneCountInString(lowBase)-queryRunes)*0.05, true
	case strings.HasPrefix(lowRel, normQuery):
		return 82.0 - float64(utf8.RuneCountInString(lowRel)-queryRunes)*0.02, true
	case strings.Contains(lowBase, normQuery):
		idx := utf8.RuneCountInString(lowBase[:strings.Index(lowBase, normQuery)])
		return 72.0 - float64(idx)*0.1, true
	case strings.Contains(lowRel, normQuery):
		idx := utf8.RuneCountInString(lowRel[:strings.Index(lowRel, normQuery)])
		return 60.0 - float64(idx)*0.05, true
	default:
		if s, ok := fuzzySubsequenceScore(lowRel, normQuery); ok {
			return s, true
		}
		return 0, false
	}
}

func fuzzySubsequenceScore(text, pattern string) (float64, bool) {
	textRunes := []rune(text)
	patternRunes := []rune(pattern)
	if len(patternRunes) == 0 {
		return 35.0, true
	}
	ti := 0
	consecutive := 0
	maxConsecutive := 0
	firstMatch := -1
	for pi := 0; pi < len(patternRunes); pi++ {
		found := false
		for ti < len(textRunes) {
			if textRunes[ti] == patternRunes[pi] {
				if firstMatch == -1 {
					firstMatch = ti
				}
				consecutive++
				if consecutive > maxConsecutive {
					maxConsecutive = consecutive
				}
				ti++
				found = true
				break
			}
			consecutive = 0
			ti++
		}
		if !found {
			return 0, false
		}
	}
	score := 35.0 + float64(maxConsecutive)*2.5 - float64(firstMatch)*0.1 - float64(len(textRunes)-len(patternRunes))*0.05
	if score < 5.0 {
		score = 5.0
	}
	if score > 55.0 {
		score = 55.0
	}
	return score, true
}

type cachedSkillFileStamp struct {
	relPath     string
	modUnixNano int64
	size        int64
}

type cachedSkillDirStamp struct {
	relPath     string
	modUnixNano int64
}

type cachedSkillsDirEntry struct {
	dirModUnixNano int64
	cachedAt       time.Time
	fileStamps     []cachedSkillFileStamp
	dirStamps      []cachedSkillDirStamp
	skills         []*corev1.SkillInfo
}

const (
	skillsDirCacheTTL          = 3 * time.Second
	maxCachedSkillDirStampDirs = 64
)

var (
	skillsDirCacheMu sync.RWMutex
	skillsDirCache   = make(map[string]cachedSkillsDirEntry)
)

// invalidateSkillsDirCache 按基础目录显式失效对应技能目录缓存（写入/覆盖技能后立即生效）。
func invalidateSkillsDirCache(baseDir string) {
	cleaned := filepath.Clean(strings.TrimSpace(baseDir))
	if cleaned == "" || cleaned == "." {
		return
	}
	suffix := "\x00" + cleaned
	skillsDirCacheMu.Lock()
	for k := range skillsDirCache {
		if strings.HasSuffix(k, suffix) {
			delete(skillsDirCache, k)
		}
	}
	skillsDirCacheMu.Unlock()
}

func cloneSkillInfos(src []*corev1.SkillInfo) []*corev1.SkillInfo {
	if len(src) == 0 {
		return nil
	}
	out := make([]*corev1.SkillInfo, len(src))
	for i, s := range src {
		if s == nil {
			continue
		}
		out[i] = proto.Clone(s).(*corev1.SkillInfo)
	}
	return out
}

func verifySkillCacheStamps(baseDir string, fileStamps []cachedSkillFileStamp, dirStamps []cachedSkillDirStamp) bool {
	for _, ds := range dirStamps {
		st, err := os.Stat(filepath.Join(baseDir, filepath.FromSlash(ds.relPath)))
		if err != nil || !st.IsDir() || st.ModTime().UnixNano() != ds.modUnixNano {
			return false
		}
	}
	for _, fsStamp := range fileStamps {
		st, err := os.Stat(filepath.Join(baseDir, filepath.FromSlash(fsStamp.relPath)))
		if err != nil || st.IsDir() || st.ModTime().UnixNano() != fsStamp.modUnixNano || st.Size() != fsStamp.size {
			return false
		}
	}
	return true
}

func scanSkillsDir(ctx context.Context, baseDir, scope string) ([]*corev1.SkillInfo, error) {
	cleanedBase := filepath.Clean(baseDir)
	info, err := os.Stat(cleanedBase)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("stat skills dir %s: %w", baseDir, err)
	}
	if !info.IsDir() {
		return nil, nil
	}

	cacheKey := scope + "\x00" + cleanedBase
	modNano := info.ModTime().UnixNano()
	now := time.Now()
	skillsDirCacheMu.RLock()
	entry, hasEntry := skillsDirCache[cacheKey]
	skillsDirCacheMu.RUnlock()
	if hasEntry &&
		entry.dirModUnixNano == modNano &&
		now.Sub(entry.cachedAt) <= skillsDirCacheTTL &&
		verifySkillCacheStamps(cleanedBase, entry.fileStamps, entry.dirStamps) {
		return cloneSkillInfos(entry.skills), nil
	}

	var (
		skills        []*corev1.SkillInfo
		fileStamps    []cachedSkillFileStamp
		dirStamps     []cachedSkillDirStamp
		cacheableDirs = true
	)
	walkErr := filepath.WalkDir(cleanedBase, func(path string, d fs.DirEntry, err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			return nil
		}
		if d.IsDir() {
			rel, rerr := filepath.Rel(cleanedBase, path)
			if rerr == nil && rel != "." {
				slashRel := filepath.ToSlash(rel)
				if strings.Count(slashRel, "/") >= 3 {
					return filepath.SkipDir
				}
				if cacheableDirs {
					if len(dirStamps) < maxCachedSkillDirStampDirs {
						if dInfo, stErr := os.Stat(path); stErr == nil && dInfo.IsDir() {
							dirStamps = append(dirStamps, cachedSkillDirStamp{
								relPath:     slashRel,
								modUnixNano: dInfo.ModTime().UnixNano(),
							})
						}
					} else {
						cacheableDirs = false
					}
				}
			}
			return nil
		}
		if d.Name() != "SKILL.md" {
			return nil
		}
		skill, parseErr := parseSkillFile(path, scope)
		if parseErr != nil {
			return nil
		}
		skills = append(skills, skill)
		if rel, rerr := filepath.Rel(cleanedBase, path); rerr == nil {
			if fInfo, stErr := os.Stat(path); stErr == nil {
				fileStamps = append(fileStamps, cachedSkillFileStamp{
					relPath:     filepath.ToSlash(rel),
					modUnixNano: fInfo.ModTime().UnixNano(),
					size:        fInfo.Size(),
				})
			}
		}
		return nil
	})
	if walkErr != nil {
		return nil, walkErr
	}
	if cacheableDirs {
		skillsDirCacheMu.Lock()
		if len(skillsDirCache) >= 64 {
			for k, v := range skillsDirCache {
				if now.Sub(v.cachedAt) > skillsDirCacheTTL {
					delete(skillsDirCache, k)
				}
			}
			if len(skillsDirCache) >= 64 {
				clear(skillsDirCache)
			}
		}
		skillsDirCache[cacheKey] = cachedSkillsDirEntry{
			dirModUnixNano: modNano,
			cachedAt:       now,
			fileStamps:     fileStamps,
			dirStamps:      dirStamps,
			skills:         cloneSkillInfos(skills),
		}
		skillsDirCacheMu.Unlock()
	}
	return skills, nil
}

func parseSkillFile(path, scope string) (*corev1.SkillInfo, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	name, desc := parseSkillFrontmatter(string(data))
	if name == "" {
		name = filepath.Base(filepath.Dir(path))
	}
	return &corev1.SkillInfo{
		Name:        name,
		Description: desc,
		Scope:       scope,
		Path:        path,
	}, nil
}

func parseSkillFrontmatter(content string) (name, description string) {
	scanner := bufio.NewScanner(strings.NewReader(content))
	if !scanner.Scan() {
		return "", ""
	}
	firstLine := strings.TrimSpace(scanner.Text())
	if firstLine != "---" {
		return "", ""
	}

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

	for scanner.Scan() {
		line := scanner.Text()
		trimmed := strings.TrimSpace(line)
		if trimmed == "---" || trimmed == "..." {
			flushBlock()
			break
		}
		if inBlockKey != "" {
			if strings.HasPrefix(line, " ") || strings.HasPrefix(line, "\t") || trimmed == "" {
				if trimmed != "" {
					blockLines = append(blockLines, trimmed)
				}
				continue
			}
			flushBlock()
		}

		idx := strings.Index(line, ":")
		if idx <= 0 {
			continue
		}
		key := strings.TrimSpace(line[:idx])
		val := strings.TrimSpace(line[idx+1:])
		if val == "|" || val == ">" || val == "|-" || val == ">-" {
			if key == "name" || key == "description" {
				inBlockKey = key
				blockLines = nil
			}
			continue
		}
		val = unquoteYAMLValue(val)
		switch key {
		case "name":
			name = val
		case "description":
			description = val
		}
	}
	flushBlock()
	return name, description
}

func unquoteYAMLValue(v string) string {
	if len(v) >= 2 {
		if (v[0] == '"' && v[len(v)-1] == '"') || (v[0] == '\'' && v[len(v)-1] == '\'') {
			return v[1 : len(v)-1]
		}
	}
	return v
}
