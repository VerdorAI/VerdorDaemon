package github

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"strings"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 关联 GitHub 仓库解析器
// ==============================

type resolvedRepo struct {
	Owner      string
	Repo       string
	MountID    string
	MountAlias string
	Branch     string
	HeadSHA    string
	Source     string // "explicit" | "setting" | "git_remote"
	ProjectID  string
	Candidates []repoCandidate
}

type repoCandidate struct {
	Slug       string `json:"slug"`
	MountID    string `json:"mountId,omitempty"`
	MountAlias string `json:"mountAlias,omitempty"`
	Branch     string `json:"branch,omitempty"`
}

func (r resolvedRepo) Slug() string {
	if r.Owner == "" || r.Repo == "" {
		return ""
	}
	return r.Owner + "/" + r.Repo
}

// resolveTargetRepo 按优先级解析目标 GitHub 仓库：
// 1. 显式传入的 owner/repo；
// 2. 插件私有设置 `default_repo`（`host.storage@v1`）；
// 3. 当前授权项目与挂载的脱敏 `host.git@v1` 远端标识（`remote_host == "github.com"`）。
func (p *Plugin) resolveTargetRepo(ctx context.Context, host *pluginsdk.HostClient, explicitOwner, explicitRepo, mountHint string) (resolvedRepo, error) {
	owner := strings.TrimSpace(explicitOwner)
	repo := strings.TrimSpace(explicitRepo)
	if owner != "" && repo != "" {
		return resolvedRepo{Owner: owner, Repo: repo, Source: "explicit"}, nil
	}

	var (
		projectID  string
		candidates []repoCandidate
		primary    resolvedRepo
	)

	if host != nil {
		// 尽最大努力读取会话与项目拓扑，收集全部 GitHub 候选挂载并触发阶段二工作区事件监听。
		if scResp, err := host.Session().GetContext(ctx, &pluginv1.GetSessionContextRequest{}); err == nil && scResp != nil && scResp.GetContext() != nil {
			projectID = strings.TrimSpace(scResp.GetContext().GetProjectId())
		}
		if topResp, err := host.Project().GetTopology(ctx, &pluginv1.GetProjectTopologyRequest{ProjectId: projectID}); err == nil && topResp != nil && topResp.GetProject() != nil {
			if projectID == "" {
				projectID = strings.TrimSpace(topResp.GetProject().GetProjectId())
			}
			mounts := append([]*pluginv1.PluginProjectMount(nil), topResp.GetProject().GetMounts()...)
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
				if !strings.EqualFold(strings.TrimSpace(sum.GetRemoteHost()), "github.com") {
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
					})
				}
				if primary.Owner == "" || (mountHint != "" && mt.GetMountId() == mountHint) {
					primary = resolvedRepo{
						Owner:      o,
						Repo:       r,
						MountID:    mt.GetMountId(),
						MountAlias: mt.GetMountAlias(),
						Branch:     sum.GetBranch(),
						HeadSHA:    sum.GetHeadSha(),
						Source:     "git_remote",
						ProjectID:  projectID,
					}
				}
			}
		} else if sumResp, sErr := host.Git().GetSummary(ctx, &pluginv1.GetGitSummaryRequest{MountId: mountHint}); sErr == nil && sumResp != nil && sumResp.GetSummary() != nil {
			sum := sumResp.GetSummary()
			if strings.EqualFold(strings.TrimSpace(sum.GetRemoteHost()), "github.com") {
				if o, r, ok := splitRepoSlug(sum.GetRemoteSlug()); ok {
					primary = resolvedRepo{
						Owner:      o,
						Repo:       r,
						MountID:    sum.GetMountId(),
						MountAlias: sum.GetMountAlias(),
						Branch:     sum.GetBranch(),
						HeadSHA:    sum.GetHeadSha(),
						Source:     "git_remote",
						ProjectID:  projectID,
					}
					candidates = append(candidates, repoCandidate{
						Slug:       o + "/" + r,
						MountID:    sum.GetMountId(),
						MountAlias: sum.GetMountAlias(),
						Branch:     sum.GetBranch(),
					})
				}
			}
		}

		if projectID != "" {
			p.ensureWorkspaceEventSubscription(ctx, host, projectID)
		}

		// 按项目作用域读取手动绑定仓库（避免项目 A 绑定的仓库劫持项目 B 的自动远端识别）。
		settingKey := defaultRepoSettingKey(projectID)
		if rawSetting, found, sErr := host.Storage().GetSetting(ctx, settingKey); sErr == nil && found {
			var savedSlug string
			if json.Unmarshal([]byte(rawSetting), &savedSlug) == nil {
				if o, r, ok := splitRepoSlug(savedSlug); ok {
					res := resolvedRepo{
						Owner:      o,
						Repo:       r,
						MountID:    primary.MountID,
						MountAlias: primary.MountAlias,
						Branch:     primary.Branch,
						HeadSHA:    primary.HeadSHA,
						Source:     "setting",
						ProjectID:  projectID,
						Candidates: candidates,
					}
					for _, c := range candidates {
						if strings.EqualFold(c.Slug, o+"/"+r) {
							res.MountID = c.MountID
							res.MountAlias = c.MountAlias
							res.Branch = c.Branch
							break
						}
					}
					return res, nil
				}
			}
		}
	}

	if primary.Owner != "" && primary.Repo != "" {
		primary.Candidates = candidates
		return primary, nil
	}
	return resolvedRepo{ProjectID: projectID, Candidates: candidates},
		errors.New(t(pluginsdk.LocaleFromContext(ctx), "repo.err_not_found", nil))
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
	var val string
	if json.Unmarshal([]byte(raw), &val) != nil {
		return "open"
	}
	return normalizeFilterState(val)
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

func (p *Plugin) currentProjectID(ctx context.Context, host *pluginsdk.HostClient) string {
	if host == nil {
		return ""
	}
	if scResp, err := host.Session().GetContext(ctx, &pluginv1.GetSessionContextRequest{}); err == nil && scResp != nil && scResp.GetContext() != nil {
		if pid := strings.TrimSpace(scResp.GetContext().GetProjectId()); pid != "" {
			return pid
		}
	}
	if topResp, err := host.Project().GetTopology(ctx, &pluginv1.GetProjectTopologyRequest{}); err == nil && topResp != nil && topResp.GetProject() != nil {
		return strings.TrimSpace(topResp.GetProject().GetProjectId())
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

func splitRepoSlug(raw string) (owner, repo string, ok bool) {
	cleaned := strings.TrimSpace(raw)
	cleaned = strings.TrimPrefix(cleaned, "https://github.com/")
	cleaned = strings.TrimPrefix(cleaned, "http://github.com/")
	cleaned = strings.TrimSuffix(cleaned, ".git")
	cleaned = strings.Trim(cleaned, "/")
	o, r, found := strings.Cut(cleaned, "/")
	if !found || o == "" || r == "" || strings.Contains(r, "/") {
		return "", "", false
	}
	return o, r, true
}
