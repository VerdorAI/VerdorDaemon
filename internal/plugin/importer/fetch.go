package importer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 外部插件源拉取与市场选择器解析
// ==============================

const (
	maxMarketplaceFetchBytes = 4 * 1024 * 1024
	defaultFetchTimeout      = 45 * time.Second
)

// FetchOptions 配置外部插件来源解析与拉取所使用的代理感知 HTTP 客户端与 Git 子进程环境变量。
type FetchOptions struct {
	HTTPClient *http.Client // 可选：远程 marketplace.json 拉取使用的 HTTP 客户端（nil 时回退默认 20s 客户端）
	GitEnv     []string     // 可选：远程 git clone / fetch 使用的环境变量切片（nil 时回退 os.Environ()）
}

// ResolvedSource 描述拉取并解析完毕的外部插件源码目录（含清理函数）。
type ResolvedSource struct {
	Ecosystem       corev1.ExternalPluginEcosystem
	SourceKind      corev1.ExternalPluginSourceKind
	Location        string
	PluginSelector  string
	MarketplaceName string
	SourceRevision  string
	PluginDir       string
	FallbackEntry   *MarketplaceEntry
	Catalog         *MarketplaceCatalog
	Cleanup         func()
}

// ResolveSource 根据来源类型解析或拉取外部插件/市场目录到安全临时区。
// 调用方务必在结束后调用返回结构中的 `Cleanup()`（如非 nil）。
func ResolveSource(
	ctx context.Context,
	sourceKind corev1.ExternalPluginSourceKind,
	location string,
	pluginSelector string,
	stagingRoot string,
) (*ResolvedSource, error) {
	return ResolveSourceWithOptions(ctx, sourceKind, location, pluginSelector, stagingRoot, FetchOptions{})
}

// ResolveSourceWithOptions 在 [ResolveSource] 基础上允许注入自定义 HTTP 客户端与 Git 代理环境变量（design/0089 §4.1）。
// 调用方务必在结束后调用返回结构中的 `Cleanup()`（如非 nil）。
func ResolveSourceWithOptions(
	ctx context.Context,
	sourceKind corev1.ExternalPluginSourceKind,
	location string,
	pluginSelector string,
	stagingRoot string,
	opts FetchOptions,
) (*ResolvedSource, error) {
	locale := i18n.LocaleFromContext(ctx)
	loc := strings.TrimSpace(location)
	if loc == "" {
		return nil, errors.New(i18n.T(locale, "plugin.importer_err_empty_location", nil))
	}
	selector := strings.TrimSpace(pluginSelector)
	if sourceKind == corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_UNSPECIFIED {
		sourceKind = inferSourceKind(loc)
	}

	var tempDir string
	cleanup := func() {
		if tempDir != "" {
			_ = os.RemoveAll(tempDir)
		}
	}

	switch sourceKind {
	case corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_LOCAL_PATH,
		corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_CLAUDE_CACHE,
		corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_CODEX_CACHE:
		absLoc, err := filepath.Abs(loc)
		if err != nil {
			return nil, errors.New(i18n.T(locale, "plugin.importer_err_resolve_local", map[string]string{"error": err.Error()}))
		}
		if !isDirExists(absLoc) {
			return nil, errors.New(i18n.T(locale, "plugin.importer_err_local_missing", map[string]string{"path": absLoc}))
		}
		rev := readGitHeadRevision(ctx, absLoc)
		return resolveFromDir(ctx, sourceKind, absLoc, loc, selector, rev, stagingRoot, cleanup, opts)

	case corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_GIT_REPO:
		if err := validateGitOrHTTPURL(loc, true); err != nil {
			return nil, err
		}
		var err error
		tempDir, err = createStagingDir(stagingRoot)
		if err != nil {
			return nil, err
		}
		if err := gitCloneShallowWithEnv(ctx, loc, "", tempDir, opts.GitEnv); err != nil {
			cleanup()
			return nil, err
		}
		rev := readGitHeadRevision(ctx, tempDir)
		return resolveFromDir(ctx, sourceKind, tempDir, loc, selector, rev, stagingRoot, cleanup, opts)

	case corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_MARKETPLACE_URL:
		if err := validateGitOrHTTPURL(loc, false); err != nil {
			return nil, err
		}
		raw, err := fetchMarketplaceJSON(ctx, loc, opts.HTTPClient)
		if err != nil {
			return nil, err
		}
		cat, err := ParseMarketplaceBytes(raw, "", corev1.ExternalPluginEcosystem_EXTERNAL_PLUGIN_ECOSYSTEM_UNSPECIFIED)
		if err != nil {
			return nil, err
		}
		if selector == "" {
			return &ResolvedSource{
				Ecosystem:       cat.Ecosystem,
				SourceKind:      sourceKind,
				Location:        loc,
				MarketplaceName: cat.Name,
				Catalog:         cat,
				Cleanup:         cleanup,
			}, nil
		}
		entry, ok := findMarketplaceEntry(cat, selector)
		if !ok {
			return nil, errors.New(i18n.T(locale, "plugin.importer_err_not_found_in_market", map[string]string{"market": cat.Name, "plugin": selector}))
		}
		var errFetch error
		tempDir, errFetch = createStagingDir(stagingRoot)
		if errFetch != nil {
			return nil, errFetch
		}
		plugDir, rev, fErr := materializeMarketplaceSource(ctx, "", entry.SourceRaw, tempDir, opts)
		if fErr != nil {
			cleanup()
			return nil, fErr
		}
		return &ResolvedSource{
			Ecosystem:       cat.Ecosystem,
			SourceKind:      sourceKind,
			Location:        loc,
			PluginSelector:  entry.Name,
			MarketplaceName: cat.Name,
			SourceRevision:  rev,
			PluginDir:       plugDir,
			FallbackEntry:   &entry,
			Catalog:         cat,
			Cleanup:         cleanup,
		}, nil

	default:
		return nil, errors.New(i18n.T(locale, "plugin.importer_err_unsupported_source_kind", map[string]string{"kind": sourceKind.String()}))
	}
}

// ==============================
// 私有目录解析、Git 浅克隆与市场来源物化
// ==============================

func resolveFromDir(
	ctx context.Context,
	sourceKind corev1.ExternalPluginSourceKind,
	dir string,
	rawLoc string,
	selector string,
	rev string,
	stagingRoot string,
	parentCleanup func(),
	opts FetchOptions,
) (*ResolvedSource, error) {
	cat, err := DetectMarketplace(dir)
	if err != nil {
		parentCleanup()
		return nil, err
	}
	if cat != nil {
		if selector == "" {
			return &ResolvedSource{
				Ecosystem:       cat.Ecosystem,
				SourceKind:      sourceKind,
				Location:        rawLoc,
				MarketplaceName: cat.Name,
				SourceRevision:  rev,
				Catalog:         cat,
				Cleanup:         parentCleanup,
			}, nil
		}
		entry, ok := findMarketplaceEntry(cat, selector)
		if !ok {
			parentCleanup()
			return nil, errors.New(i18n.T(i18n.LocaleFromContext(ctx), "plugin.importer_err_not_found_in_market", map[string]string{"market": cat.Name, "plugin": selector}))
		}
		subTemp, sErr := createStagingDir(stagingRoot)
		if sErr != nil {
			parentCleanup()
			return nil, sErr
		}
		combinedCleanup := func() {
			_ = os.RemoveAll(subTemp)
			parentCleanup()
		}
		plugDir, subRev, mErr := materializeMarketplaceSource(ctx, dir, entry.SourceRaw, subTemp, opts)
		if mErr != nil {
			combinedCleanup()
			return nil, mErr
		}
		if subRev == "" {
			subRev = rev
		}
		return &ResolvedSource{
			Ecosystem:       cat.Ecosystem,
			SourceKind:      sourceKind,
			Location:        rawLoc,
			PluginSelector:  entry.Name,
			MarketplaceName: cat.Name,
			SourceRevision:  subRev,
			PluginDir:       plugDir,
			FallbackEntry:   &entry,
			Catalog:         cat,
			Cleanup:         combinedCleanup,
		}, nil
	}

	return &ResolvedSource{
		SourceKind:     sourceKind,
		Location:       rawLoc,
		PluginSelector: selector,
		SourceRevision: rev,
		PluginDir:      dir,
		Cleanup:        parentCleanup,
	}, nil
}

func materializeMarketplaceSource(
	ctx context.Context,
	marketplaceRoot string,
	sourceRaw json.RawMessage,
	tempDir string,
	opts FetchOptions,
) (pluginDir string, revision string, err error) {
	locale := i18n.LocaleFromContext(ctx)
	trimmed := strings.TrimSpace(string(sourceRaw))
	if trimmed == "" || trimmed == "null" {
		return "", "", errors.New(i18n.T(locale, "plugin.importer_err_missing_source", nil))
	}

	// 情况 1：相对路径字符串（"./plugins/foo"）
	var relPath string
	if json.Unmarshal(sourceRaw, &relPath) == nil && strings.TrimSpace(relPath) != "" {
		if marketplaceRoot == "" {
			return "", "", errors.New(i18n.T(locale, "plugin.importer_err_url_rel_unsupported", map[string]string{"path": relPath}))
		}
		resolved, rErr := resolveSafeSubdir(marketplaceRoot, relPath)
		if rErr != nil {
			return "", "", rErr
		}
		return resolved, readGitHeadRevision(ctx, marketplaceRoot), nil
	}

	// 情况 2：结构化 source 对象
	var obj struct {
		Source string `json:"source"`
		Path   string `json:"path"`
		Repo   string `json:"repo"`
		URL    string `json:"url"`
		Ref    string `json:"ref"`
		SHA    string `json:"sha"`
	}
	if uErr := json.Unmarshal(sourceRaw, &obj); uErr != nil {
		return "", "", errors.New(i18n.T(locale, "plugin.importer_err_parse_source", map[string]string{"error": uErr.Error()}))
	}

	switch strings.ToLower(strings.TrimSpace(obj.Source)) {
	case "local":
		if marketplaceRoot == "" {
			return "", "", errors.New(i18n.T(locale, "plugin.importer_err_local_disallowed", nil))
		}
		resolved, rErr := resolveSafeSubdir(marketplaceRoot, obj.Path)
		if rErr != nil {
			return "", "", rErr
		}
		return resolved, readGitHeadRevision(ctx, marketplaceRoot), nil

	case "github":
		repo := strings.TrimSpace(obj.Repo)
		if repo == "" || strings.Contains(repo, "..") || !strings.Contains(repo, "/") {
			return "", "", errors.New(i18n.T(locale, "plugin.importer_err_invalid_github_repo", map[string]string{"repo": repo}))
		}
		repoURL := "https://github.com/" + strings.TrimPrefix(repo, "/") + ".git"
		ref := utility.FirstNonBlank(obj.SHA, obj.Ref)
		if cErr := gitCloneShallowWithEnv(ctx, repoURL, ref, tempDir, opts.GitEnv); cErr != nil {
			return "", "", cErr
		}
		return tempDir, readGitHeadRevision(ctx, tempDir), nil

	case "url":
		if vErr := validateGitOrHTTPURL(obj.URL, true); vErr != nil {
			return "", "", vErr
		}
		ref := utility.FirstNonBlank(obj.SHA, obj.Ref)
		if cErr := gitCloneShallowWithEnv(ctx, obj.URL, ref, tempDir, opts.GitEnv); cErr != nil {
			return "", "", cErr
		}
		return tempDir, readGitHeadRevision(ctx, tempDir), nil

	case "git-subdir":
		if vErr := validateGitOrHTTPURL(obj.URL, true); vErr != nil {
			return "", "", vErr
		}
		ref := utility.FirstNonBlank(obj.SHA, obj.Ref)
		if cErr := gitCloneShallowWithEnv(ctx, obj.URL, ref, tempDir, opts.GitEnv); cErr != nil {
			return "", "", cErr
		}
		resolved, rErr := resolveSafeSubdir(tempDir, obj.Path)
		if rErr != nil {
			return "", "", rErr
		}
		return resolved, readGitHeadRevision(ctx, tempDir), nil

	default:
		return "", "", errors.New(i18n.T(locale, "plugin.importer_err_unsupported_market_source", map[string]string{"source": obj.Source}))
	}
}

func findMarketplaceEntry(cat *MarketplaceCatalog, selector string) (MarketplaceEntry, bool) {
	name, _ := splitPluginSelector(selector)
	for _, e := range cat.Entries {
		if strings.EqualFold(e.Name, selector) || strings.EqualFold(e.Name, name) {
			return e, true
		}
	}
	return MarketplaceEntry{}, false
}

func inferSourceKind(loc string) corev1.ExternalPluginSourceKind {
	lower := strings.ToLower(loc)
	if strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://") {
		if strings.HasSuffix(lower, ".json") || strings.Contains(lower, "marketplace.json") {
			return corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_MARKETPLACE_URL
		}
		return corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_GIT_REPO
	}
	if strings.HasPrefix(lower, "ssh://") || strings.HasPrefix(lower, "git@") || strings.HasSuffix(lower, ".git") {
		return corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_GIT_REPO
	}
	return corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_LOCAL_PATH
}

func validateGitOrHTTPURL(raw string, allowGit bool) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.HasPrefix(trimmed, "-") {
		return fmt.Errorf("无效 URL %q", raw)
	}
	if allowGit && strings.HasPrefix(trimmed, "git@") {
		if strings.ContainsAny(trimmed, " \t\r\n") {
			return fmt.Errorf("无效 git URL %q", raw)
		}
		return nil
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return fmt.Errorf("无效 URL %q: %w", raw, err)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme == "http" || scheme == "https" {
		if u.Host == "" {
			return fmt.Errorf("URL %q 缺少主机名", raw)
		}
		return nil
	}
	if allowGit && scheme == "ssh" && u.Host != "" {
		return nil
	}
	return fmt.Errorf("不支持的 URL 协议 %q", u.Scheme)
}

func fetchMarketplaceJSON(ctx context.Context, rawURL string, httpClient *http.Client) ([]byte, error) {
	reqCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	client := httpClient
	if client == nil {
		client = &http.Client{Timeout: 20 * time.Second}
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("请求市场清单失败: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("请求市场清单返回 HTTP %d", resp.StatusCode)
	}
	return io.ReadAll(io.LimitReader(resp.Body, maxMarketplaceFetchBytes))
}

func gitCommandEnv(baseEnv []string) []string {
	var env []string
	if len(baseEnv) > 0 {
		env = append(make([]string, 0, len(baseEnv)+2), baseEnv...)
	} else {
		env = os.Environ()
	}
	return append(env, "GIT_TERMINAL_PROMPT=0", "LC_ALL=C")
}

func gitCloneShallow(ctx context.Context, repoURL, ref, destDir string) error {
	return gitCloneShallowWithEnv(ctx, repoURL, ref, destDir, nil)
}

func gitCloneShallowWithEnv(ctx context.Context, repoURL, ref, destDir string, gitEnv []string) error {
	cloneCtx, cancel := context.WithTimeout(ctx, defaultFetchTimeout)
	defer cancel()

	if strings.HasPrefix(strings.TrimSpace(ref), "-") {
		return fmt.Errorf("非法 Git ref %q", ref)
	}
	args := []string{"clone", "--depth", "1"}
	if ref != "" && !isFullGitSHA(ref) {
		args = append(args, "--branch", ref)
	}
	args = append(args, "--", repoURL, destDir)
	cmd := utility.NewHiddenCommandContext(cloneCtx, "git", args...)
	cmd.Env = gitCommandEnv(gitEnv)
	out, err := cmd.CombinedOutput()
	if err != nil {
		// 若指定了 SHA，克隆默认分支后再尝试 fetch/checkout 指定 SHA。
		if isFullGitSHA(ref) {
			if errFallback := gitCloneAndCheckoutSHAWithEnv(cloneCtx, repoURL, ref, destDir, gitEnv); errFallback == nil {
				return nil
			}
		}
		return fmt.Errorf("git clone %q 失败: %v (%s)", repoURL, err, strings.TrimSpace(string(out)))
	}
	if isFullGitSHA(ref) {
		_ = gitCheckoutSHAWithEnv(cloneCtx, destDir, ref, gitEnv)
	}
	return nil
}

func gitCloneAndCheckoutSHAWithEnv(ctx context.Context, repoURL, sha, destDir string, gitEnv []string) error {
	_ = os.RemoveAll(destDir)
	if err := os.MkdirAll(destDir, 0o700); err != nil {
		return err
	}
	cmd := utility.NewHiddenCommandContext(ctx, "git", "clone", "--depth", "1", "--", repoURL, destDir)
	cmd.Env = gitCommandEnv(gitEnv)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("%v: %s", err, strings.TrimSpace(string(out)))
	}
	return gitCheckoutSHAWithEnv(ctx, destDir, sha, gitEnv)
}

func gitCheckoutSHAWithEnv(ctx context.Context, dir, sha string, gitEnv []string) error {
	if !isFullGitSHA(sha) {
		return fmt.Errorf("非法 Git commit SHA %q", sha)
	}
	fetchCmd := utility.NewHiddenCommandContext(ctx, "git", "-C", dir, "fetch", "--depth", "1", "origin", sha)
	fetchCmd.Env = gitCommandEnv(gitEnv)
	_ = fetchCmd.Run()

	chkCmd := utility.NewHiddenCommandContext(ctx, "git", "-C", dir, "checkout", "--detach", sha)
	chkCmd.Env = gitCommandEnv(nil)
	return chkCmd.Run()
}

func readGitHeadRevision(ctx context.Context, dir string) string {
	cmdCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	cmd := utility.NewHiddenCommandContext(cmdCtx, "git", "-C", dir, "rev-parse", "HEAD")
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "LC_ALL=C")
	out, err := cmd.Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

func createStagingDir(stagingRoot string) (string, error) {
	base := strings.TrimSpace(stagingRoot)
	if base == "" {
		base = os.TempDir()
	}
	if err := os.MkdirAll(base, 0o700); err != nil {
		return "", fmt.Errorf("create staging root %q: %w", base, err)
	}
	return os.MkdirTemp(base, "import-*")
}

func isFullGitSHA(s string) bool {
	if len(s) != 40 {
		return false
	}
	for _, r := range s {
		if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'f') || (r >= 'A' && r <= 'F')) {
			return false
		}
	}
	return true
}
