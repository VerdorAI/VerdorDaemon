package github

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 关联 GitHub 仓库与挂载解析器
// ==============================

type resolvedRepo struct {
	Host       string
	Owner      string
	Repo       string
	MountID    string
	MountAlias string
	Branch     string
	HeadSHA    string
	Source     string // "explicit" | "setting" | "git_remote"
	ProjectID  string
	ScopeKey   string // 持久化设置隔离键：有真实 ProjectID 时等于 ProjectID，欢迎草稿多仓态为 "draft:<sha256[:12]>"（design/0102）
	Candidates []repoCandidate
}

func (r resolvedRepo) settingScopeKey() string {
	if s := strings.TrimSpace(r.ScopeKey); s != "" {
		return s
	}
	return strings.TrimSpace(r.ProjectID)
}

type repoCandidate struct {
	Slug       string `json:"slug"`
	MountID    string `json:"mountId,omitempty"`
	MountAlias string `json:"mountAlias,omitempty"`
	Branch     string `json:"branch,omitempty"`
	HeadSHA    string `json:"headSha,omitempty"`
}

// Slug 返回 `owner/repo` 格式的仓库规范标识；任一字段为空时返回空字符串。
func (r resolvedRepo) Slug() string {
	if r.Owner == "" || r.Repo == "" {
		return ""
	}
	return r.Owner + "/" + r.Repo
}

// WebHost 返回规范化后的 GitHub Web 主机名，未显式设置时回退为默认 `github.com`。
func (r resolvedRepo) WebHost() string {
	if strings.TrimSpace(r.Host) != "" {
		return r.Host
	}
	return defaultGitHubHost
}

// RepoWebURL 返回指向当前目标仓库的 HTTPS 网页根地址；仓库标识不完整时返回空字符串。
func (r resolvedRepo) RepoWebURL() string {
	if r.Slug() == "" {
		return ""
	}
	return fmt.Sprintf("https://%s/%s/%s", r.WebHost(), r.Owner, r.Repo)
}

// resolveTargetRepo 按优先级解析目标 GitHub 仓库：
//  1. 显式传入的 owner/repo（同时自动匹配当前项目内同名远端的本地 MountID / Branch）；
//  2. 插件私有按项目设置 `default_repo:<projectID>`（`host.storage@v1`）；
//  3. 当前授权项目与挂载的脱敏 `host.git@v1` 远端标识（`remote_host` 匹配 `github.com` 或配置的 `github_host`）。
func (p *Plugin) resolveTargetRepo(ctx context.Context, host *pluginsdk.HostClient, explicitOwner, explicitRepo, mountHint string) (resolvedRepo, error) {
	ghHost := p.resolveGitHubHost(ctx, host)
	owner := strings.TrimSpace(explicitOwner)
	repo := strings.TrimSpace(explicitRepo)

	var (
		projectID  string
		scopeKey   string
		candidates []repoCandidate
		primary    resolvedRepo
	)

	if host != nil {
		if scResp, err := host.Session().GetContext(ctx, &pluginv1.GetSessionContextRequest{}); err == nil && scResp != nil && scResp.GetContext() != nil {
			projectID = strings.TrimSpace(scResp.GetContext().GetProjectId())
		}
		if topResp, err := host.Project().GetTopology(ctx, &pluginv1.GetProjectTopologyRequest{ProjectId: projectID}); err == nil && topResp != nil && topResp.GetProject() != nil {
			if projectID == "" {
				projectID = strings.TrimSpace(topResp.GetProject().GetProjectId())
			}
			mounts := append([]*pluginv1.PluginProjectMount(nil), topResp.GetProject().GetMounts()...)
			if projectID != "" {
				scopeKey = projectID
			} else {
				scopeKey = deriveDraftScopeKey(mounts)
			}
			sort.SliceStable(mounts, func(i, j int) bool {
				if mounts[i].GetSortOrder() != mounts[j].GetSortOrder() {
					return mounts[i].GetSortOrder() < mounts[j].GetSortOrder()
				}
				return strings.ToLower(mounts[i].GetMountAlias()) < strings.ToLower(mounts[j].GetMountAlias())
			})
			seenSlug := make(map[string]bool)
			for _, mt := range mounts {
				if mt == nil || mt.GetMountId() == "" || strings.EqualFold(mt.GetStatus(), "detached") {
					continue
				}
				sumResp, sErr := host.Git().GetSummary(ctx, &pluginv1.GetGitSummaryRequest{MountId: mt.GetMountId()})
				if sErr != nil || sumResp == nil || sumResp.GetSummary() == nil {
					continue
				}
				sum := sumResp.GetSummary()
				if !isMatchingGitHubRemoteHost(sum.GetRemoteHost(), ghHost) {
					continue
				}
				o, r, ok := splitRepoSlug(sum.GetRemoteSlug())
				if !ok {
					continue
				}
				slug := o + "/" + r
				slugLower := strings.ToLower(slug)
				if !seenSlug[slugLower] {
					seenSlug[slugLower] = true
					candidates = append(candidates, repoCandidate{
						Slug:       slug,
						MountID:    mt.GetMountId(),
						MountAlias: mt.GetMountAlias(),
						Branch:     sum.GetBranch(),
						HeadSHA:    sum.GetHeadSha(),
					})
				}
				if primary.Owner == "" || (mountHint != "" && mt.GetMountId() == mountHint) {
					primary = resolvedRepo{
						Host:       ghHost,
						Owner:      o,
						Repo:       r,
						MountID:    mt.GetMountId(),
						MountAlias: mt.GetMountAlias(),
						Branch:     sum.GetBranch(),
						HeadSHA:    sum.GetHeadSha(),
						Source:     "git_remote",
						ProjectID:  projectID,
						ScopeKey:   scopeKey,
					}
				}
			}
		} else if sumResp, sErr := host.Git().GetSummary(ctx, &pluginv1.GetGitSummaryRequest{MountId: mountHint}); sErr == nil && sumResp != nil && sumResp.GetSummary() != nil {
			sum := sumResp.GetSummary()
			if isMatchingGitHubRemoteHost(sum.GetRemoteHost(), ghHost) {
				if o, r, ok := splitRepoSlug(sum.GetRemoteSlug()); ok {
					primary = resolvedRepo{
						Host:       ghHost,
						Owner:      o,
						Repo:       r,
						MountID:    sum.GetMountId(),
						MountAlias: sum.GetMountAlias(),
						Branch:     sum.GetBranch(),
						HeadSHA:    sum.GetHeadSha(),
						Source:     "git_remote",
						ProjectID:  projectID,
						ScopeKey:   scopeKey,
					}
					candidates = append(candidates, repoCandidate{
						Slug:       o + "/" + r,
						MountID:    sum.GetMountId(),
						MountAlias: sum.GetMountAlias(),
						Branch:     sum.GetBranch(),
						HeadSHA:    sum.GetHeadSha(),
					})
				}
			}
		}

		if projectID != "" {
			p.ensureWorkspaceEventSubscription(ctx, host, projectID)
		}
	}
	if scopeKey == "" {
		scopeKey = projectID
	}

	// 1. 显式传入 owner/repo 时，强制执行标识符白名单校验防路径穿越，并保留已识别的本地同名仓库挂载信息。
	if owner != "" || repo != "" {
		if owner == "" || repo == "" || strings.Contains(owner, "..") || strings.Contains(repo, "..") ||
			!ghOwnerRepoRe.MatchString(owner) || !ghOwnerRepoRe.MatchString(repo) {
			return resolvedRepo{}, errors.New(t(pluginsdk.LocaleFromContext(ctx), "repo.err_invalid_slug", nil))
		}
		res := resolvedRepo{
			Host:       ghHost,
			Owner:      owner,
			Repo:       repo,
			Source:     "explicit",
			ProjectID:  projectID,
			ScopeKey:   scopeKey,
			Candidates: candidates,
		}
		for _, c := range candidates {
			if strings.EqualFold(c.Slug, owner+"/"+repo) {
				res.MountID = c.MountID
				res.MountAlias = c.MountAlias
				res.Branch = c.Branch
				res.HeadSHA = c.HeadSHA
				break
			}
		}
		return res, nil
	}

	// 2. 按项目或草稿隔离作用域读取手动绑定仓库。
	if host != nil {
		settingKey := defaultRepoSettingKey(scopeKey)
		if rawSetting, found, sErr := host.Storage().GetSetting(ctx, settingKey); sErr == nil && found {
			if savedSlug := parseSettingString(rawSetting); savedSlug != "" {
				if o, r, ok := splitRepoSlug(savedSlug); ok {
					res := resolvedRepo{
						Host:       ghHost,
						Owner:      o,
						Repo:       r,
						Source:     "setting",
						ProjectID:  projectID,
						ScopeKey:   scopeKey,
						Candidates: candidates,
					}
					for _, c := range candidates {
						if strings.EqualFold(c.Slug, o+"/"+r) {
							res.MountID = c.MountID
							res.MountAlias = c.MountAlias
							res.Branch = c.Branch
							res.HeadSHA = c.HeadSHA
							break
						}
					}
					return res, nil
				}
			}
		}
	}

	// 3. 回落到当前工作区 Git 远端仓库。
	if primary.Owner != "" && primary.Repo != "" {
		primary.Host = ghHost
		primary.ScopeKey = scopeKey
		primary.Candidates = candidates
		return primary, nil
	}
	return resolvedRepo{Host: ghHost, ProjectID: projectID, ScopeKey: scopeKey, Candidates: candidates},
		errors.New(t(pluginsdk.LocaleFromContext(ctx), "repo.err_not_found", nil))
}

func isMatchingGitHubRemoteHost(remoteHost, configuredHost string) bool {
	rh := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(remoteHost), "."))
	if rh == "" {
		return false
	}
	if rh == defaultGitHubHost || rh == "www."+defaultGitHubHost {
		return true
	}
	ch := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(configuredHost), "."))
	return ch != "" && rh == ch
}

func defaultRepoSettingKey(projectID string) string {
	pid := strings.TrimSpace(projectID)
	if pid != "" {
		return settingDefaultKey + ":" + pid
	}
	return settingDefaultKey
}

func filterStateSettingKey(projectID string) string {
	pid := strings.TrimSpace(projectID)
	if pid != "" {
		return settingFilterKey + ":" + pid
	}
	return settingFilterKey
}

func normalizeFilterState(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "closed":
		return "closed"
	case "all":
		return "all"
	default:
		return "open"
	}
}

func (p *Plugin) readFilterState(ctx context.Context, host *pluginsdk.HostClient, projectID string) string {
	if host == nil {
		return "open"
	}
	raw, found, err := host.Storage().GetSetting(ctx, filterStateSettingKey(projectID))
	if err != nil || !found {
		return "open"
	}
	return normalizeFilterState(parseSettingString(raw))
}

func (p *Plugin) saveFilterState(ctx context.Context, host *pluginsdk.HostClient, projectID, state string) error {
	if host == nil {
		return errors.New(t(pluginsdk.LocaleFromContext(ctx), "client.err_host_unavailable", nil))
	}
	norm := normalizeFilterState(state)
	raw, _ := json.Marshal(norm)
	_, err := host.Storage().SetSetting(ctx, &pluginv1.SetSettingRequest{
		Key:       filterStateSettingKey(projectID),
		ValueJson: string(raw),
	})
	return err
}

// deriveDraftScopeKey 为欢迎态草稿多仓作用域派生确定性隔离键 "draft:<sha256[:12]>"，
// 确保草稿态切仓与筛选状态绝不污染无后缀全局 "default_repo" 或 "filter_state"（design/0102）。
func deriveDraftScopeKey(mounts []*pluginv1.PluginProjectMount) string {
	var draftIDs []string
	for _, mt := range mounts {
		if mt == nil || strings.EqualFold(mt.GetStatus(), "detached") {
			continue
		}
		id := strings.TrimSpace(mt.GetMountId())
		if strings.HasPrefix(id, "draft:") {
			draftIDs = append(draftIDs, id)
		}
	}
	if len(draftIDs) == 0 {
		return ""
	}
	sort.Strings(draftIDs)
	sum := sha256.Sum256([]byte(strings.Join(draftIDs, ",")))
	return "draft:" + hex.EncodeToString(sum[:])[:12]
}

// currentProjectOrDraftScopeKey 返回当前授权项目的持久化隔离键；
// 若处于欢迎态无 project_id 的草稿多仓作用域，则按排序后的 draft:* 挂载集合派生 "draft:<12hex>"（design/0102）。
func (p *Plugin) currentProjectOrDraftScopeKey(ctx context.Context, host *pluginsdk.HostClient) string {
	if host == nil {
		return ""
	}
	if scResp, err := host.Session().GetContext(ctx, &pluginv1.GetSessionContextRequest{}); err == nil && scResp != nil && scResp.GetContext() != nil {
		if pid := strings.TrimSpace(scResp.GetContext().GetProjectId()); pid != "" {
			return pid
		}
	}
	if topResp, err := host.Project().GetTopology(ctx, &pluginv1.GetProjectTopologyRequest{}); err == nil && topResp != nil && topResp.GetProject() != nil {
		if pid := strings.TrimSpace(topResp.GetProject().GetProjectId()); pid != "" {
			return pid
		}
		return deriveDraftScopeKey(topResp.GetProject().GetMounts())
	}
	return ""
}

func (p *Plugin) saveDefaultRepo(ctx context.Context, host *pluginsdk.HostClient, projectID, slug string) error {
	loc := pluginsdk.LocaleFromContext(ctx)
	if host == nil {
		return errors.New(t(loc, "client.err_host_unavailable", nil))
	}
	o, r, ok := splitRepoSlug(slug)
	if !ok {
		return errors.New(t(loc, "repo.err_invalid_slug", nil))
	}
	raw, _ := json.Marshal(o + "/" + r)
	_, err := host.Storage().SetSetting(ctx, &pluginv1.SetSettingRequest{
		Key:       defaultRepoSettingKey(projectID),
		ValueJson: string(raw),
	})
	return err
}

func (p *Plugin) clearDefaultRepo(ctx context.Context, host *pluginsdk.HostClient, projectID string) error {
	if host == nil {
		return errors.New(t(pluginsdk.LocaleFromContext(ctx), "client.err_host_unavailable", nil))
	}
	_, err := host.Storage().DeleteSetting(ctx, &pluginv1.DeleteSettingRequest{
		Key: defaultRepoSettingKey(projectID),
	})
	return err
}

func parseSettingString(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	var decoded string
	if err := json.Unmarshal([]byte(trimmed), &decoded); err == nil {
		return strings.TrimSpace(decoded)
	}
	return strings.Trim(trimmed, `"`)
}

func splitRepoSlug(raw string) (owner, repo string, ok bool) {
	cleaned := strings.TrimSpace(raw)
	if idx := strings.Index(cleaned, "://"); idx >= 0 {
		rest := cleaned[idx+3:]
		if slashIdx := strings.IndexByte(rest, '/'); slashIdx >= 0 {
			cleaned = rest[slashIdx+1:]
		}
	}
	cleaned = strings.TrimSuffix(cleaned, ".git")
	cleaned = strings.Trim(cleaned, "/")
	o, r, found := strings.Cut(cleaned, "/")
	if !found || o == "" || r == "" || strings.Contains(r, "/") {
		return "", "", false
	}
	if !ghOwnerRepoRe.MatchString(o) || !ghOwnerRepoRe.MatchString(r) {
		return "", "", false
	}
	return o, r, true
}
