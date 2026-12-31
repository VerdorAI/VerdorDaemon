package project

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"
	"weak"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
)

// ==============================
// 私有常量、单飞结构与安全校验规则
// ==============================

const (
	defaultGitHubIconBaseURL = "https://github.com"
	repoIconMaxBytes         = 64 * 1024 // GitHub 组织图标最大允许体积（64 KiB，对齐 design/0076 §3.1）
	repoIconFetchTimeout     = 5 * time.Second
	repoIconMaxRedirects     = 3
	repoIconFailureCooldown  = 5 * time.Minute // 失败低频冷却时间窗，避免离线/404 时高频重试
	gitMetaMaxFileBytes      = 64 * 1024       // .git / HEAD / commondir / config 单文件安全读取上限
)

var (
	githubOwnerPattern    = regexp.MustCompile(`^[A-Za-z0-9](?:[A-Za-z0-9-]{0,38})$`)
	repoIDSafePattern     = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)
	gitHostSafePattern    = regexp.MustCompile(`^[A-Za-z0-9.-]{1,253}$`)
	gitSegmentSafePattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)
)

// knownRepoRuleFiles 是单项目详情页探测的项目级规则与说明文档白名单。
var knownRepoRuleFiles = []string{
	"AGENTS.md",
	"CLAUDE.md",
	"GEMINI.md",
	"ARCHITECTURE.md",
	"README.md",
}

// iconFetchFlight 表示同一 repoID 正在进行中的单飞图标抓取任务。
type iconFetchFlight struct {
	done    chan struct{}
	dataURL string
	ok      bool
}

// ==============================
// 导出项目探测、网络代理注入与图标缓存生命周期方法
// ==============================

type projectProxyBinding struct {
	mgr       *netproxy.Manager
	transport http.RoundTripper
}

var (
	projectProxyMu       sync.RWMutex
	projectProxyBindings = make(map[weak.Pointer[Manager]]*projectProxyBinding)
)

// WithNetworkProxy 为项目管理器注入全链路网络代理中枢（ProfileApp），供 GitHub 组织图标安全抓取使用（design/0089 §4.1）。
func WithNetworkProxy(mgr *netproxy.Manager) Option {
	return func(m *Manager) {
		m.SetNetworkProxy(mgr)
	}
}

// SetNetworkProxy 动态注入或更新项目管理器使用的全链路网络代理中枢（ProfileApp）；
// 传入 nil 时清除代理注入并回退默认 HTTP 传输。
func (m *Manager) SetNetworkProxy(mgr *netproxy.Manager) {
	if m == nil {
		return
	}
	wp := weak.Make(m)
	if mgr == nil {
		projectProxyMu.Lock()
		delete(projectProxyBindings, wp)
		projectProxyMu.Unlock()
		return
	}
	tr := mgr.Transport(netproxy.ProfileApp, repoIconFetchTimeout)
	projectProxyMu.Lock()
	_, existed := projectProxyBindings[wp]
	projectProxyBindings[wp] = &projectProxyBinding{mgr: mgr, transport: tr}
	projectProxyMu.Unlock()
	if !existed {
		runtime.AddCleanup(m, func(key weak.Pointer[Manager]) {
			projectProxyMu.Lock()
			delete(projectProxyBindings, key)
			projectProxyMu.Unlock()
		}, wp)
	}
}

func (m *Manager) networkProxyTransport() http.RoundTripper {
	if m == nil {
		return nil
	}
	wp := weak.Make(m)
	projectProxyMu.RLock()
	binding := projectProxyBindings[wp]
	projectProxyMu.RUnlock()
	if binding == nil {
		return nil
	}
	return binding.transport
}

// repoIconCacheDir 返回守护进程私有的项目图标缓存目录路径（~/.verdor/daemon/cache/repo-icons）。
func (m *Manager) repoIconCacheDir() string {
	root := strings.TrimSpace(m.paths.RootDir)
	if root == "" {
		return ""
	}
	return filepath.Join(root, "cache", "repo-icons")
}

// clearRepoIconState 在项目移出白名单时清空该项目的失败冷却记录。
func (m *Manager) clearRepoIconState(repoID string) {
	m.iconMu.Lock()
	delete(m.iconFailedAt, repoID)
	m.iconMu.Unlock()
}

// InspectRegisteredRepo 实时探测指定已登记项目的 .git 元数据、路径可达性、规则文件与项目自带技能，
// 并在命中 GitHub 仓库且缺缓存或显式要求刷新时同步安全拉取组织图标（design/0076）。
func (m *Manager) InspectRegisteredRepo(
	ctx context.Context,
	repoID string,
	refreshIcon bool,
) (*contracts.RegisteredRepoInspection, error) {
	repoID = strings.TrimSpace(repoID)
	if repoID == "" {
		return nil, fmt.Errorf("%w: repo_id is required", contracts.ErrInvalidArgument)
	}
	rec, err := m.store.GetRegisteredRepo(ctx, repoID)
	if err != nil {
		return nil, err
	}

	pathExists := m.dirExistsNoSymlinkEscape(rec.OriginRootPath)
	var gitMeta *contracts.RepoGitMeta
	var ruleFiles []contracts.RepoContextFile
	var skills []string

	if pathExists {
		gitMeta = m.detectRepoGitMeta(rec.OriginRootPath)
		ruleFiles = scanRepoContextFiles(rec.OriginRootPath)
		skills = scanRepoProjectSkills(rec.OriginRootPath)
	} else {
		gitMeta = &contracts.RepoGitMeta{IsGitRepo: false, HostKind: "none"}
	}
	rec.GitMeta = gitMeta

	cacheDir := m.repoIconCacheDir()
	iconDataURL := readCachedRepoIconDataURL(cacheDir, rec.RepoID)
	iconSource := rec.IconSource

	if gitMeta != nil && gitMeta.HostKind == "github" && gitMeta.RemoteOwner != "" {
		if refreshIcon || iconDataURL == "" {
			if fetched, ok := m.fetchAndCacheGitHubIconSingleflight(ctx, rec.RepoID, gitMeta.RemoteOwner, refreshIcon); ok {
				iconDataURL = fetched
				iconSource = "github"
			}
		} else if iconSource == "" {
			iconSource = "github"
		}
	} else if refreshIcon && (gitMeta == nil || gitMeta.HostKind != "github") {
		removeCachedRepoIcon(cacheDir, rec.RepoID)
		iconDataURL = ""
		iconSource = ""
	}

	rec.IconDataURL = iconDataURL
	rec.IconSource = iconSource
	m.persistRepoMetadataBestEffort(ctx, rec.RepoID, gitMeta, iconSource)

	return &contracts.RegisteredRepoInspection{
		Repo:          rec,
		PathExists:    pathExists,
		RuleFiles:     ruleFiles,
		ProjectSkills: skills,
	}, nil
}

// triggerAsyncGitHubIconFetch 在后台异步抓取 GitHub 组织图标并写回缓存与元数据，绝不阻塞登记响应。
// 受单飞去重、失败冷却与守护进程生命周期 Context 保护；落盘成功后广播 RepoLibraryChanged。
func (m *Manager) triggerAsyncGitHubIconFetch(repoID, owner string) {
	cacheDir := m.repoIconCacheDir()
	if cacheDir == "" || !repoIDSafePattern.MatchString(repoID) || !githubOwnerPattern.MatchString(owner) {
		return
	}

	m.iconMu.Lock()
	if _, running := m.iconInFlight[repoID]; running {
		m.iconMu.Unlock()
		return
	}
	if failedAt, hasFailed := m.iconFailedAt[repoID]; hasFailed && m.now().Sub(failedAt) < repoIconFailureCooldown {
		m.iconMu.Unlock()
		return
	}
	m.iconMu.Unlock()

	m.notifierMu.RLock()
	parentCtx := m.lifetimeCtx
	publish := m.publishRepoLibraryChanged
	m.notifierMu.RUnlock()
	if parentCtx == nil {
		parentCtx = context.Background()
	}

	go func() {
		ctx, cancel := context.WithTimeout(parentCtx, repoIconFetchTimeout+2*time.Second)
		defer cancel()
		if _, ok := m.fetchAndCacheGitHubIconSingleflight(ctx, repoID, owner, false); !ok {
			return
		}
		rec, err := m.store.GetRegisteredRepo(ctx, repoID)
		if err != nil || rec == nil {
			// 在途拉取期间若已被移出项目库，立即清理残留缓存文件防止孤儿泄漏。
			removeCachedRepoIcon(cacheDir, repoID)
			return
		}
		m.persistRepoMetadataBestEffort(ctx, repoID, rec.GitMeta, "github")
		if publish != nil {
			publish(repoID, "updated")
		}
	}()
}

// attachCachedIconsToRepos 为项目列表批量回填本地缓存图标 Data URL，并按需补填缺失的本地 .git 探测元数据。
func (m *Manager) attachCachedIconsToRepos(ctx context.Context, repos []*contracts.RegisteredRepoRecord) {
	cacheDir := m.repoIconCacheDir()
	for _, rec := range repos {
		if rec == nil {
			continue
		}
		if rec.GitMeta == nil && m.dirExistsNoSymlinkEscape(rec.OriginRootPath) {
			rec.GitMeta = m.detectRepoGitMeta(rec.OriginRootPath)
			m.persistRepoMetadataBestEffort(ctx, rec.RepoID, rec.GitMeta, rec.IconSource)
		}
		if dataURL := readCachedRepoIconDataURL(cacheDir, rec.RepoID); dataURL != "" {
			rec.IconDataURL = dataURL
			if rec.IconSource == "" && rec.GitMeta != nil && rec.GitMeta.HostKind == "github" {
				rec.IconSource = "github"
			}
		} else if rec.GitMeta != nil && rec.GitMeta.HostKind == "github" && rec.GitMeta.RemoteOwner != "" {
			// 存量项目首次补齐图标时静默异步抓取（内置单飞与失败冷却），不阻塞当前列表返回。
			m.triggerAsyncGitHubIconFetch(rec.RepoID, rec.GitMeta.RemoteOwner)
		}
	}
}

func (m *Manager) persistRepoMetadataBestEffort(
	ctx context.Context,
	repoID string,
	gitMeta *contracts.RepoGitMeta,
	iconSource string,
) {
	ms, ok := m.store.(contracts.RepoMetadataStore)
	if !ok {
		return
	}
	_ = ms.UpdateRegisteredRepoMetadata(ctx, repoID, gitMeta, iconSource)
}

// ==============================
// 私有 .git 本地解析实现（零外部子进程 + 符号链接/体积防护）
// ==============================

func (m *Manager) dirExistsNoSymlinkEscape(rootDir string) bool {
	if _, _, err := m.validateManagedRepoPath(rootDir); err != nil {
		return false
	}
	info, err := os.Lstat(rootDir)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return false
	}
	return true
}

func (m *Manager) isProtectedDaemonSubpath(target string) bool {
	cleanTarget := filepath.Clean(target)
	for _, root := range []string{m.paths.RootDir, m.paths.ProjectsDir} {
		if strings.TrimSpace(root) == "" {
			continue
		}
		cleanRoot := filepath.Clean(root)
		rel, err := filepath.Rel(cleanRoot, cleanTarget)
		if err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return true
		}
	}
	return false
}

func readRegularFileLimited(path string, maxBytes int64) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("not a regular file")
	}
	if info.Size() > maxBytes {
		return nil, errors.New("file exceeds size limit")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, errors.New("file exceeds size limit")
	}
	return data, nil
}

// DetectGitRemoteIdentity 以零子进程开销读取本地仓库目录（兼容普通目录与 Worktree `.git` 文件）的
// 主远端（优先 `origin`，回退首个 remote），返回脱敏规范化后的 `(remoteHost, remoteSlug)`（如 `"github.com"`, `"owner/repo"`）。
// 严格剥离任何 URL 凭据（userinfo）、端口号、`.git` 后缀与本地 `file://`/文件系统路径。
func DetectGitRemoteIdentity(rootDir string) (remoteHost, remoteSlug string) {
	gitDir, commonDir, ok := resolveLocalGitDirsRaw(rootDir)
	if !ok {
		return "", ""
	}
	remoteURL := readGitPrimaryRemoteURL(commonDir)
	if remoteURL == "" && commonDir != gitDir {
		remoteURL = readGitPrimaryRemoteURL(gitDir)
	}
	return parseGitRemoteHostAndSlug(remoteURL)
}

// DetectGitRepoHostKind 以零子进程开销探测本地目录是否为 Git 仓库并识别托管平台标识
//（`"github"` / `"gitlab"` / `"gitea"` / `"bitbucket"` / `"local"`；非 Git 仓库返回 `false, ""`，design/0102）。
func DetectGitRepoHostKind(rootDir string) (isGitRepo bool, hostKind string) {
	gitDir, commonDir, ok := resolveLocalGitDirsRaw(rootDir)
	if !ok {
		return false, ""
	}
	remoteURL := readGitPrimaryRemoteURL(commonDir)
	if remoteURL == "" && commonDir != gitDir {
		remoteURL = readGitPrimaryRemoteURL(gitDir)
	}
	if host, _, _, _ := parseGitRemoteURL(remoteURL); host != "" {
		return true, host
	}
	return true, "local"
}

func resolveLocalGitDirsRaw(rootDir string) (gitDir, commonDir string, ok bool) {
	dotGit := filepath.Join(strings.TrimSpace(rootDir), ".git")
	info, err := os.Lstat(dotGit)
	if err != nil || info.Mode()&os.ModeSymlink != 0 {
		return "", "", false
	}
	if info.IsDir() {
		return dotGit, dotGit, true
	}
	if !info.Mode().IsRegular() {
		return "", "", false
	}
	raw, err := readRegularFileLimited(dotGit, gitMetaMaxFileBytes)
	if err != nil {
		return "", "", false
	}
	line := strings.TrimSpace(string(raw))
	const prefix = "gitdir:"
	if !strings.HasPrefix(strings.ToLower(line), prefix) {
		return "", "", false
	}
	target := strings.TrimSpace(line[len(prefix):])
	if target == "" {
		return "", "", false
	}
	if !filepath.IsAbs(target) {
		target = filepath.Clean(filepath.Join(rootDir, target))
	} else {
		target = filepath.Clean(target)
	}
	st, sErr := os.Lstat(target)
	if sErr != nil || st.Mode()&os.ModeSymlink != 0 || !st.IsDir() {
		return "", "", false
	}
	if resolvedTarget, rErr := filepath.EvalSymlinks(target); rErr != nil || filepath.Clean(resolvedTarget) != target {
		// 仅允许规范路径与真实路径一致（排除祖先软链跳板），在 macOS /var -> /private/var 等系统符号链接下先对齐 rootDir 规范前缀再核验。
		resolvedRoot, rootErr := filepath.EvalSymlinks(strings.TrimSpace(rootDir))
		if rErr != nil || rootErr != nil || !strings.HasPrefix(filepath.Clean(resolvedTarget), filepath.Clean(resolvedRoot)) {
			return "", "", false
		}
		target = filepath.Clean(resolvedTarget)
	}
	common := target
	if commBytes, cErr := readRegularFileLimited(filepath.Join(target, "commondir"), gitMetaMaxFileBytes); cErr == nil {
		if rel := strings.TrimSpace(string(commBytes)); rel != "" {
			var cand string
			if filepath.IsAbs(rel) {
				cand = filepath.Clean(rel)
			} else {
				cand = filepath.Clean(filepath.Join(target, rel))
			}
			if cst, csErr := os.Lstat(cand); csErr == nil && cst.Mode()&os.ModeSymlink == 0 && cst.IsDir() {
				if resolvedCand, rcErr := filepath.EvalSymlinks(cand); rcErr == nil {
					common = filepath.Clean(resolvedCand)
				}
			}
		}
	}
	return target, common, true
}

func parseGitRemoteHostAndSlug(raw string) (remoteHost, remoteSlug string) {
	raw = strings.TrimSpace(raw)
	if raw == "" || strings.ContainsAny(raw, " \t\r\n?#\"'<>") {
		return "", ""
	}
	var host, pathPart string
	if strings.Contains(raw, "://") {
		u, err := url.Parse(raw)
		if err != nil {
			return "", ""
		}
		scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
		if scheme != "http" && scheme != "https" && scheme != "ssh" && scheme != "git" {
			return "", ""
		}
		host = strings.ToLower(strings.TrimSpace(u.Hostname()))
		pathPart = strings.TrimPrefix(u.Path, "/")
	} else if atIdx := strings.Index(raw, "@"); atIdx > 0 {
		user := raw[:atIdx]
		if strings.ContainsAny(user, `/\:`) {
			return "", ""
		}
		rest := raw[atIdx+1:]
		h, p, ok := strings.Cut(rest, ":")
		if !ok {
			return "", ""
		}
		host = strings.ToLower(strings.TrimSpace(h))
		pathPart = strings.TrimPrefix(strings.TrimSpace(p), "/")
	} else {
		return "", ""
	}
	if host == "" || !gitHostSafePattern.MatchString(host) || strings.HasPrefix(host, ".") || strings.HasSuffix(host, ".") || strings.Contains(host, "..") {
		return "", ""
	}
	pathPart = strings.TrimSuffix(strings.TrimSuffix(pathPart, "/"), ".git")
	segments := strings.Split(pathPart, "/")
	if len(segments) < 2 {
		return "", ""
	}
	for _, seg := range segments {
		if seg == "" || seg == "." || seg == ".." || !gitSegmentSafePattern.MatchString(seg) {
			return "", ""
		}
	}
	owner := segments[0]
	repo := segments[len(segments)-1]
	return host, owner + "/" + repo
}

// detectRepoGitMeta 解析本地目录的 .git（兼容普通目录与 Worktree .git 文件），
// 读取 HEAD 分支与 remote.origin.url（若无 origin 则回退首个 remote），零子进程开销。
func (m *Manager) detectRepoGitMeta(rootDir string) *contracts.RepoGitMeta {
	gitDir, commonDir, ok := m.resolveLocalGitDirs(rootDir)
	if !ok {
		return &contracts.RepoGitMeta{
			IsGitRepo: false,
			HostKind:  "none",
		}
	}

	branch := readGitHeadBranch(gitDir)
	remoteURL := readGitPrimaryRemoteURL(commonDir)
	if remoteURL == "" && commonDir != gitDir {
		remoteURL = readGitPrimaryRemoteURL(gitDir)
	}

	meta := &contracts.RepoGitMeta{
		IsGitRepo:     true,
		HostKind:      "local",
		CurrentBranch: branch,
	}
	if host, owner, repo, webURL := parseGitRemoteURL(remoteURL); host != "" {
		meta.HostKind = host
		meta.RemoteOwner = owner
		meta.RemoteRepo = repo
		meta.RemoteWebURL = webURL
	}
	return meta
}

func (m *Manager) resolveLocalGitDirs(rootDir string) (gitDir, commonDir string, ok bool) {
	dotGit := filepath.Join(rootDir, ".git")
	info, err := os.Lstat(dotGit)
	if err != nil || info.Mode()&os.ModeSymlink != 0 {
		return "", "", false
	}
	if info.IsDir() {
		return dotGit, dotGit, true
	}
	if !info.Mode().IsRegular() {
		return "", "", false
	}
	// Worktree 或子模块的 .git 文件形如：gitdir: /path/to/.git/worktrees/xxx
	raw, err := readRegularFileLimited(dotGit, gitMetaMaxFileBytes)
	if err != nil {
		return "", "", false
	}
	line := strings.TrimSpace(string(raw))
	const prefix = "gitdir:"
	if !strings.HasPrefix(strings.ToLower(line), prefix) {
		return "", "", false
	}
	target := strings.TrimSpace(line[len(prefix):])
	if target == "" {
		return "", "", false
	}
	if !filepath.IsAbs(target) {
		target = filepath.Clean(filepath.Join(rootDir, target))
	} else {
		target = filepath.Clean(target)
	}
	if m.isProtectedDaemonSubpath(target) {
		return "", "", false
	}
	st, sErr := os.Lstat(target)
	if sErr != nil || st.Mode()&os.ModeSymlink != 0 || !st.IsDir() {
		return "", "", false
	}
	common := target
	if commBytes, cErr := readRegularFileLimited(filepath.Join(target, "commondir"), gitMetaMaxFileBytes); cErr == nil {
		if rel := strings.TrimSpace(string(commBytes)); rel != "" {
			var cand string
			if filepath.IsAbs(rel) {
				cand = filepath.Clean(rel)
			} else {
				cand = filepath.Clean(filepath.Join(target, rel))
			}
			if !m.isProtectedDaemonSubpath(cand) {
				if cst, csErr := os.Lstat(cand); csErr == nil && cst.Mode()&os.ModeSymlink == 0 && cst.IsDir() {
					common = cand
				}
			}
		}
	}
	return target, common, true
}

func readGitHeadBranch(gitDir string) string {
	raw, err := readRegularFileLimited(filepath.Join(gitDir, "HEAD"), gitMetaMaxFileBytes)
	if err != nil {
		return ""
	}
	line := strings.TrimSpace(string(raw))
	const refPrefix = "ref: refs/heads/"
	if strings.HasPrefix(line, refPrefix) {
		return strings.TrimSpace(strings.TrimPrefix(line, refPrefix))
	}
	if len(line) >= 7 && !strings.Contains(line, " ") {
		return line[:7]
	}
	return ""
}

func readGitPrimaryRemoteURL(gitDir string) string {
	raw, err := readRegularFileLimited(filepath.Join(gitDir, "config"), gitMetaMaxFileBytes)
	if err != nil {
		return ""
	}

	var (
		currentRemote string
		originURL     string
		fallbackURL   string
	)
	scanner := bufio.NewScanner(bytes.NewReader(raw))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, ";") {
			continue
		}
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			section := strings.TrimSpace(line[1 : len(line)-1])
			currentRemote = ""
			if strings.HasPrefix(strings.ToLower(section), "remote ") {
				quoted := strings.TrimSpace(section[len("remote "):])
				currentRemote = strings.Trim(quoted, `"`)
			}
			continue
		}
		if currentRemote == "" {
			continue
		}
		k, v, hasEq := strings.Cut(line, "=")
		if !hasEq || !strings.EqualFold(strings.TrimSpace(k), "url") {
			continue
		}
		val := strings.TrimSpace(v)
		if val == "" {
			continue
		}
		if strings.EqualFold(currentRemote, "origin") {
			originURL = val
			break
		}
		if fallbackURL == "" {
			fallbackURL = val
		}
	}
	if originURL != "" {
		return originURL
	}
	return fallbackURL
}

// parseGitRemoteURL 解析标准 HTTPS / SSH / SCP-style Git 远端地址，返回托管平台标识与仓库坐标。
func parseGitRemoteURL(raw string) (hostKind, owner, repo, webURL string) {
	raw = strings.TrimSpace(raw)
	if raw == "" || strings.ContainsAny(raw, " \t\r\n?#\"'<>") {
		return "", "", "", ""
	}

	var host, pathPart string
	if strings.Contains(raw, "://") {
		u, err := url.Parse(raw)
		if err != nil {
			return "", "", "", ""
		}
		host = strings.ToLower(u.Hostname())
		pathPart = strings.TrimPrefix(u.Path, "/")
	} else if atIdx := strings.Index(raw, "@"); atIdx >= 0 {
		// SCP 风格：git@github.com:VerdorAI/VerdorDesktop.git
		rest := raw[atIdx+1:]
		h, p, ok := strings.Cut(rest, ":")
		if !ok {
			return "", "", "", ""
		}
		host = strings.ToLower(strings.TrimSpace(h))
		pathPart = strings.TrimPrefix(strings.TrimSpace(p), "/")
	} else {
		return "", "", "", ""
	}

	if !gitHostSafePattern.MatchString(host) || strings.HasPrefix(host, ".") || strings.HasSuffix(host, ".") || strings.Contains(host, "..") {
		return "", "", "", ""
	}

	pathPart = strings.TrimSuffix(strings.TrimSuffix(pathPart, "/"), ".git")
	segments := strings.Split(pathPart, "/")
	if len(segments) < 2 {
		return "", "", "", ""
	}
	for _, seg := range segments {
		if seg == "" || seg == "." || seg == ".." || !gitSegmentSafePattern.MatchString(seg) {
			return "", "", "", ""
		}
	}
	owner = segments[0]
	repo = segments[len(segments)-1]

	switch {
	case host == "github.com":
		if !githubOwnerPattern.MatchString(owner) {
			return "", "", "", ""
		}
		return "github", owner, repo, fmt.Sprintf("https://github.com/%s/%s", owner, repo)
	case host == "gitlab.com" || strings.Contains(host, "gitlab"):
		return "gitlab", owner, repo, fmt.Sprintf("https://%s/%s", host, pathPart)
	case host == "bitbucket.org":
		return "bitbucket", owner, repo, fmt.Sprintf("https://bitbucket.org/%s/%s", owner, repo)
	case strings.Contains(host, "gitea") || host == "codeberg.org":
		return "gitea", owner, repo, fmt.Sprintf("https://%s/%s", host, pathPart)
	default:
		return "local", owner, repo, ""
	}
}

// ==============================
// 私有 GitHub 图标安全拉取、单飞并发合并与原子缓存管理
// ==============================

func isAllowedGitHubIconHost(host string, allowLocalTest bool) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	if allowLocalTest && (h == "127.0.0.1" || h == "localhost") {
		return true
	}
	return h == "github.com" ||
		h == "avatars.githubusercontent.com" ||
		strings.HasSuffix(h, ".githubusercontent.com")
}

func detectImageMimeAndExt(data []byte) (mimeType, ext string, ok bool) {
	if len(data) < 12 {
		return "", "", false
	}
	switch {
	case bytes.HasPrefix(data, []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}):
		return "image/png", ".png", true
	case bytes.HasPrefix(data, []byte{0xff, 0xd8, 0xff}):
		return "image/jpeg", ".jpg", true
	case bytes.HasPrefix(data, []byte("RIFF")) && bytes.Equal(data[8:12], []byte("WEBP")):
		return "image/webp", ".webp", true
	default:
		return "", "", false
	}
}

func (m *Manager) fetchAndCacheGitHubIconSingleflight(
	ctx context.Context,
	repoID, owner string,
	forceRefresh bool,
) (string, bool) {
	cacheDir := m.repoIconCacheDir()
	if cacheDir == "" || !repoIDSafePattern.MatchString(repoID) || !githubOwnerPattern.MatchString(owner) {
		return "", false
	}

	m.iconMu.Lock()
	if existing, ok := m.iconInFlight[repoID]; ok {
		m.iconMu.Unlock()
		select {
		case <-existing.done:
			return existing.dataURL, existing.ok
		case <-ctx.Done():
			return "", false
		}
	}
	if !forceRefresh {
		if failedAt, hasFailed := m.iconFailedAt[repoID]; hasFailed && m.now().Sub(failedAt) < repoIconFailureCooldown {
			m.iconMu.Unlock()
			return "", false
		}
	} else {
		delete(m.iconFailedAt, repoID)
	}
	flight := &iconFetchFlight{done: make(chan struct{})}
	m.iconInFlight[repoID] = flight
	baseURL := m.iconBaseURL
	m.iconMu.Unlock()

	dataURL, ok := fetchAndCacheGitHubIconWithTransport(ctx, baseURL, cacheDir, repoID, owner, m.networkProxyTransport())
	if ok {
		// 落盘后再次核对项目是否仍在白名单，避免 UnregisterRepo 并发交错导致孤儿缓存文件残留。
		if rec, err := m.store.GetRegisteredRepo(ctx, repoID); err != nil || rec == nil {
			removeCachedRepoIcon(cacheDir, repoID)
			dataURL = ""
			ok = false
		}
	}

	m.iconMu.Lock()
	flight.dataURL = dataURL
	flight.ok = ok
	close(flight.done)
	delete(m.iconInFlight, repoID)
	if ok {
		delete(m.iconFailedAt, repoID)
	} else {
		m.iconFailedAt[repoID] = m.now()
	}
	m.iconMu.Unlock()

	return dataURL, ok
}

func ensurePrivateIconCacheDir(cacheDir string) error {
	parent := filepath.Dir(cacheDir)
	if err := ensurePrivateProjectionDir(parent); err != nil {
		return err
	}
	return ensurePrivateProjectionDir(cacheDir)
}

func fetchAndCacheGitHubIcon(ctx context.Context, baseURL, cacheDir, repoID, owner string) (string, bool) {
	return fetchAndCacheGitHubIconWithTransport(ctx, baseURL, cacheDir, repoID, owner, nil)
}

func fetchAndCacheGitHubIconWithTransport(ctx context.Context, baseURL, cacheDir, repoID, owner string, transport http.RoundTripper) (string, bool) {
	if cacheDir == "" || !repoIDSafePattern.MatchString(repoID) || !githubOwnerPattern.MatchString(owner) {
		return "", false
	}
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if base == "" {
		base = defaultGitHubIconBaseURL
	}
	targetURL := fmt.Sprintf("%s/%s.png?size=96", base, owner)

	isLocalTest := strings.HasPrefix(base, "http://127.0.0.1") || strings.HasPrefix(base, "http://localhost")
	client := &http.Client{
		Timeout:   repoIconFetchTimeout,
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= repoIconMaxRedirects {
				return errors.New("too many redirects")
			}
			if !isLocalTest && req.URL.Scheme != "https" {
				return errors.New("redirect to non-https disallowed")
			}
			if !isAllowedGitHubIconHost(req.URL.Hostname(), isLocalTest) {
				return errors.New("redirect host disallowed")
			}
			return nil
		},
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return "", false
	}
	req.Header.Set("User-Agent", "VerdorDaemon/1.0")
	req.Header.Set("Accept", "image/png,image/webp,image/jpeg")

	resp, err := client.Do(req)
	if err != nil {
		return "", false
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", false
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, repoIconMaxBytes+1))
	if err != nil || len(body) == 0 || len(body) > repoIconMaxBytes {
		return "", false
	}
	mimeType, ext, ok := detectImageMimeAndExt(body)
	if !ok {
		return "", false
	}

	if err := ensurePrivateIconCacheDir(cacheDir); err != nil {
		return "", false
	}
	finalPath := filepath.Join(cacheDir, repoID+ext)
	if err := writeFileAtomically(finalPath, body, 0o600); err != nil {
		return "", false
	}
	// 仅在原子替换成功后移除不同扩展名的旧缓存，避免先删后写产生读窗口空洞或竞态冲突。
	for _, otherExt := range []string{".png", ".webp", ".jpg"} {
		if otherExt != ext {
			_ = os.Remove(filepath.Join(cacheDir, repoID+otherExt))
		}
	}
	return "data:" + mimeType + ";base64," + base64.StdEncoding.EncodeToString(body), true
}

func readCachedRepoIconDataURL(cacheDir, repoID string) string {
	if cacheDir == "" || !repoIDSafePattern.MatchString(repoID) {
		return ""
	}
	for _, ext := range []string{".png", ".webp", ".jpg"} {
		p := filepath.Join(cacheDir, repoID+ext)
		data, err := readRegularFileLimited(p, repoIconMaxBytes)
		if err != nil || len(data) == 0 {
			continue
		}
		mimeType, _, ok := detectImageMimeAndExt(data)
		if !ok {
			continue
		}
		return "data:" + mimeType + ";base64," + base64.StdEncoding.EncodeToString(data)
	}
	return ""
}

func removeCachedRepoIcon(cacheDir, repoID string) {
	if cacheDir == "" || !repoIDSafePattern.MatchString(repoID) {
		return
	}
	for _, ext := range []string{".png", ".webp", ".jpg"} {
		_ = os.Remove(filepath.Join(cacheDir, repoID+ext))
	}
}

// ==============================
// 私有项目规则文件与技能目录扫描
// ==============================

func scanRepoContextFiles(rootDir string) []contracts.RepoContextFile {
	out := make([]contracts.RepoContextFile, 0, len(knownRepoRuleFiles))
	for _, name := range knownRepoRuleFiles {
		full := filepath.Join(rootDir, name)
		info, err := os.Lstat(full)
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		out = append(out, contracts.RepoContextFile{
			Name:      name,
			Path:      full,
			SizeBytes: info.Size(),
		})
	}
	return out
}

func scanRepoProjectSkills(rootDir string) []string {
	seen := make(map[string]struct{})
	skillParents := [][2]string{
		{".agents", "skills"},
		{".claude", "skills"},
	}
	for _, parts := range skillParents {
		first := filepath.Join(rootDir, parts[0])
		if info, err := os.Lstat(first); err != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			continue
		}
		dir := filepath.Join(first, parts[1])
		if info, err := os.Lstat(dir); err != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			continue
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, entry := range entries {
			if !entry.IsDir() || entry.Type()&os.ModeSymlink != 0 || strings.HasPrefix(entry.Name(), ".") {
				continue
			}
			// 仅收录包含常规 SKILL.md 文件的规范技能目录
			if info, err := os.Lstat(filepath.Join(dir, entry.Name(), "SKILL.md")); err == nil && info.Mode().IsRegular() {
				seen[entry.Name()] = struct{}{}
			}
		}
	}
	if len(seen) == 0 {
		return nil
	}
	out := make([]string, 0, len(seen))
	for name := range seen {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}
