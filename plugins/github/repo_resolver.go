package github

import (
	"context"
	"encoding/json"
	"errors"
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
			for _, mt := range topResp.GetProject().GetMounts() {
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
				cand := repoCandidate{
					Slug:       o + "/" + r,
					MountID:    mt.GetMountId(),
					MountAlias: mt.GetMountAlias(),
					Branch:     sum.GetBranch(),
				}
				candidates = append(candidates, cand)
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
		errors.New("未识别到关联的 GitHub 仓库：请在参数中指定 owner/repo，或在 GitHub 右侧面板绑定默认仓库")
}

func defaultRepoSettingKey(projectID string) string {
	pid := strings.TrimSpace(projectID)
	if pid != "" {
		return settingDefaultKey + ":" + pid
	}
	return settingDefaultKey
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
	if host == nil {
		return errors.New("宿主回调通道不可用")
	}
	o, r, ok := splitRepoSlug(slug)
	if !ok {
		return errors.New("仓库格式应为 owner/repo（例如 VerdorAI/VerdorDaemon）")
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
		return errors.New("宿主回调通道不可用")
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
