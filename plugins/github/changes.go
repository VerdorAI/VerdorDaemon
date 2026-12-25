package github

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// QueryData 切片数据源与本地 host.git@v1 优先聚合（spec/0005、design/0078 §4.2 & §5.4）
// ==============================

const (
	maxPRFilesCount     = 300
	maxDiffSliceBytes   = 256 * 1024
	maxInlinePatchBytes = 64 * 1024
	defaultSliceStaleMs = 30000
	commitSliceStaleMs  = 60000
)

type sliceFileCommentItem struct {
	ID        string `json:"id"`
	FilePath  string `json:"filePath"`
	Side      string `json:"side"`
	Line      int    `json:"line"`
	StartLine int    `json:"startLine"`
	EndLine   int    `json:"endLine"`
	Author    string `json:"author"`
	CreatedAt string `json:"createdAt,omitempty"`
	Body      string `json:"body"`
	Resolved  bool   `json:"resolved,omitempty"`
	Outdated  bool   `json:"outdated,omitempty"`
	ThreadID  string `json:"threadId,omitempty"`
}

type sliceFileChangeItem struct {
	ID           string                 `json:"id"`
	Path         string                 `json:"path"`
	PreviousPath string                 `json:"previousPath,omitempty"`
	Status       string                 `json:"status"`
	Additions    int                    `json:"additions"`
	Deletions    int                    `json:"deletions"`
	IsBinary     bool                   `json:"isBinary"`
	UnifiedDiff  string                 `json:"unifiedDiff,omitempty"`
	Patch        string                 `json:"patch,omitempty"`
	PatchDataKey string                 `json:"patchDataKey,omitempty"`
	Truncated    bool                   `json:"truncated"`
	CommentCount int                    `json:"commentCount,omitempty"`
	Comments     []sliceFileCommentItem `json:"comments,omitempty"`
	DiffRef      map[string]any         `json:"diffRef,omitempty"`
}

type unifiedCommitItem struct {
	Hash              string   `json:"hash"`
	ShortHash         string   `json:"shortHash"`
	ParentHashes      []string `json:"parentHashes,omitempty"`
	Subject           string   `json:"subject"`
	Body              string   `json:"body,omitempty"`
	AuthorName        string   `json:"authorName"`
	AuthorLogin       string   `json:"authorLogin,omitempty"`
	AuthorTimeUnix    int64    `json:"authorTimeUnix,omitempty"`
	Date              string   `json:"date,omitempty"`
	Refs              []string `json:"refs,omitempty"`
	IsHead            bool     `json:"isHead,omitempty"`
	Unpushed          bool     `json:"unpushed,omitempty"`
	ChangedFilesCount int      `json:"changedFilesCount,omitempty"`
	Additions         int      `json:"additions,omitempty"`
	Deletions         int      `json:"deletions,omitempty"`
	URL               string   `json:"url,omitempty"`
	Source            string   `json:"source"` // "local_git" | "github_rest"
}

// QueryData 按独立 `data_key` 提供 PR 文件树、单文件 Diff、提交拓扑、CI 检查、
// 本地优先 Commit 变更与分支对比切片，并支持确定性 SHA-256 ETag `NotModified` 缓存协商。
func (p *Plugin) QueryData(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.QueryDataRequest) (*pluginv1.QueryDataResponse, error) {
	ctx, loc := withRequestLocale(ctx, req.GetLocale())
	key := strings.TrimSpace(req.GetDataKey())
	if key == "" {
		return &pluginv1.QueryDataResponse{ErrorMessage: t(loc, "changes.err_invalid_data_key", map[string]string{"key": key})}, nil
	}

	var (
		payload any
		staleMs uint32 = defaultSliceStaleMs
		err     error
	)

	repoHint := extractStringField(req.GetParamsJson(), "repo", "slug")

	switch {
	case strings.HasPrefix(key, "pr:"):
		payload, err = p.queryPRSlice(ctx, host, loc, strings.TrimPrefix(key, "pr:"), repoHint)
	case strings.HasPrefix(key, "commit:"):
		staleMs = commitSliceStaleMs
		payload, err = p.queryCommitSlice(ctx, host, loc, strings.TrimPrefix(key, "commit:"), repoHint)
	case strings.HasPrefix(key, "compare:"):
		payload, err = p.queryCompareSlice(ctx, host, loc, strings.TrimPrefix(key, "compare:"))
	default:
		return &pluginv1.QueryDataResponse{
			ErrorMessage: t(loc, "changes.err_invalid_data_key", map[string]string{"key": key}),
		}, nil
	}

	if err != nil {
		return &pluginv1.QueryDataResponse{ErrorMessage: err.Error()}, nil
	}
	rawJSON, mErr := json.Marshal(payload)
	if mErr != nil {
		return &pluginv1.QueryDataResponse{ErrorMessage: mErr.Error()}, nil
	}
	etag := computeSliceETag(rawJSON)
	if known := strings.TrimSpace(req.GetKnownEtag()); known != "" && known == etag {
		return &pluginv1.QueryDataResponse{
			NotModified:  true,
			Etag:         etag,
			StaleAfterMs: staleMs,
		}, nil
	}
	return &pluginv1.QueryDataResponse{
		NotModified:  false,
		Etag:         etag,
		PayloadJson:  string(rawJSON),
		StaleAfterMs: staleMs,
	}, nil
}

func computeSliceETag(payload []byte) string {
	sum := sha256.Sum256(payload)
	return "sha256:" + hex.EncodeToString(sum[:16])
}

func (p *Plugin) queryPRSlice(ctx context.Context, host *pluginsdk.HostClient, loc, rest, repoHint string) (any, error) {
	var targetPart, subKind, filePath string
	if idx := strings.Index(rest, ":diff:"); idx > 0 {
		targetPart = rest[:idx]
		subKind = "diff"
		filePath = strings.TrimSpace(rest[idx+len(":diff:"):])
	} else if idx := strings.LastIndexByte(rest, ':'); idx > 0 {
		targetPart = rest[:idx]
		subKind = rest[idx+1:]
	}
	if repoHint != "" && !strings.Contains(targetPart, "#") {
		targetPart = repoHint + "#" + targetPart
	}
	target, num, err := p.parseRepoAndNumberSpec(ctx, host, loc, targetPart)
	if err != nil {
		return nil, err
	}

	switch subKind {
	case "files":
		files, truncated, fErr := p.fetchPullRequestFiles(ctx, host, target.Owner, target.Repo, num, maxPRFilesCount)
		if fErr != nil {
			return nil, fErr
		}
		reviewComments, _ := p.fetchPullRequestReviewComments(ctx, host, target.Owner, target.Repo, num)
		byFile := groupReviewCommentsByFile(reviewComments)
		items := make([]sliceFileChangeItem, 0, len(files))
		for _, f := range files {
			items = append(items, buildPRFileSliceItem(target.Slug(), num, f, byFile[f.Filename]))
		}
		return map[string]any{
			"repo":      target.Slug(),
			"number":    num,
			"truncated": truncated,
			"files":     items,
		}, nil

	case "diff":
		if filePath == "" {
			return nil, errors.New(t(loc, "changes.err_missing_file_path", nil))
		}
		return p.buildSinglePRFileDiffPayload(ctx, host, target, num, filePath)

	case "commits":
		commits, cErr := p.fetchPullRequestCommits(ctx, host, target.Owner, target.Repo, num, 50)
		if cErr != nil {
			return nil, cErr
		}
		items := make([]unifiedCommitItem, 0, len(commits))
		for _, c := range commits {
			items = append(items, convertRemoteCommitToUnified(c))
		}
		return map[string]any{
			"repo":    target.Slug(),
			"number":  num,
			"commits": items,
		}, nil

	case "checks":
		pr, pErr := p.fetchPullRequest(ctx, host, target.Owner, target.Repo, num)
		if pErr != nil {
			return nil, pErr
		}
		ref := strings.TrimSpace(pr.Head.SHA)
		if ref == "" {
			ref = strings.TrimSpace(pr.Head.Ref)
		}
		var checks []ghCheckRun
		if ref != "" {
			if runs, rErr := p.fetchCheckRuns(ctx, host, target.Owner, target.Repo, ref); rErr == nil && runs != nil {
				checks = runs.CheckRuns
			}
		}
		cs := summarizeCheckRuns(checks, loc)
		return map[string]any{
			"repo":    target.Slug(),
			"number":  num,
			"ref":     ref,
			"summary": cs.Text,
			"tone":    cs.Tone,
			"checks":  checks,
		}, nil

	default:
		return nil, errors.New(t(loc, "changes.err_invalid_data_key", map[string]string{"key": "pr:" + rest}))
	}
}

func (p *Plugin) buildSinglePRFileDiffPayload(ctx context.Context, host *pluginsdk.HostClient, target resolvedRepo, num int, filePath string) (map[string]any, error) {
	files, _, err := p.fetchPullRequestFiles(ctx, host, target.Owner, target.Repo, num, maxPRFilesCount)
	if err != nil {
		return nil, err
	}
	var matched *ghPRFile
	for i := range files {
		if files[i].Filename == filePath {
			matched = &files[i]
			break
		}
	}
	if matched == nil {
		return nil, errors.New(t(pluginsdk.LocaleFromContext(ctx), "client.err_not_found", nil))
	}

	normStatus := normalizeGitFileStatus(matched.Status)
	isBinary := matched.Patch == "" && (matched.Additions == 0 && matched.Deletions == 0 && matched.Changes == 0 && normStatus != "A" && normStatus != "D" && normStatus != "R")
	rawPatch := matched.Patch
	if rawPatch == "" && !isBinary {
		if fullDiff, dErr := p.fetchPullRequestRawDiff(ctx, host, target.Owner, target.Repo, num); dErr == nil && fullDiff != "" {
			rawPatch = extractSingleFileFromUnifiedDiff(fullDiff, filePath)
		}
	}
	unified := ensureUnifiedDiffHeader(matched.PreviousFilename, matched.Filename, normStatus, rawPatch)
	unified, truncated := clampUnifiedDiffBytes(unified, maxDiffSliceBytes)

	return map[string]any{
		"repo":         target.Slug(),
		"number":       num,
		"path":         matched.Filename,
		"previousPath": matched.PreviousFilename,
		"status":       normStatus,
		"additions":    matched.Additions,
		"deletions":    matched.Deletions,
		"isBinary":     isBinary,
		"unifiedDiff":  unified,
		"patch":        unified,
		"truncated":    truncated,
	}, nil
}

func (p *Plugin) queryCommitSlice(ctx context.Context, host *pluginsdk.HostClient, loc, rest, repoHint string) (any, error) {
	var targetPart, subKind, filePath string
	if idx := strings.Index(rest, ":diff:"); idx > 0 {
		targetPart = rest[:idx]
		subKind = "diff"
		filePath = strings.TrimSpace(rest[idx+len(":diff:"):])
	} else if strings.HasSuffix(rest, ":files") {
		targetPart = strings.TrimSuffix(rest, ":files")
		subKind = "files"
	} else {
		return nil, errors.New(t(loc, "changes.err_invalid_data_key", map[string]string{"key": "commit:" + rest}))
	}
	if repoHint != "" && !strings.Contains(targetPart, "@") {
		targetPart = repoHint + "@" + targetPart
	}

	target, sha, err := p.parseRepoAndSHASpec(ctx, host, loc, targetPart)
	if err != nil {
		return nil, err
	}

	switch subKind {
	case "files":
		commitMeta, files, filesTrunc, err := p.resolveCommitChanges(ctx, host, target, sha)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"repo":      target.Slug(),
			"mountId":   target.MountID,
			"sha":       commitMeta.Hash,
			"source":    commitMeta.Source,
			"commit":    commitMeta,
			"truncated": filesTrunc,
			"files":     files,
		}, nil

	case "diff":
		if filePath == "" {
			return nil, errors.New(t(loc, "changes.err_missing_file_path", nil))
		}
		return p.resolveCommitSingleFileDiff(ctx, host, target, sha, filePath)

	default:
		return nil, errors.New(t(loc, "changes.err_invalid_data_key", map[string]string{"key": "commit:" + rest}))
	}
}

func (p *Plugin) queryCompareSlice(ctx context.Context, host *pluginsdk.HostClient, loc, rest string) (any, error) {
	if host == nil {
		return nil, errors.New(t(loc, "client.err_host_unavailable", nil))
	}
	dotsIdx := strings.Index(rest, "...")
	if dotsIdx <= 0 {
		return nil, errors.New(t(loc, "changes.err_invalid_data_key", map[string]string{"key": "compare:" + rest}))
	}
	left := rest[:dotsIdx]
	headRef := strings.TrimSpace(rest[dotsIdx+3:])
	if headRef == "" {
		headRef = "HEAD"
	}
	var mountID, baseRef string
	if colonIdx := strings.IndexByte(left, ':'); colonIdx >= 0 {
		mountID = strings.TrimSpace(left[:colonIdx])
		baseRef = strings.TrimSpace(left[colonIdx+1:])
	} else {
		baseRef = strings.TrimSpace(left)
	}
	if baseRef == "" {
		baseRef = "main"
	}
	if mountID == "" {
		if target, rErr := p.resolveTargetRepo(ctx, host, "", "", ""); rErr == nil {
			mountID = target.MountID
		}
	}

	resp, err := host.Git().CompareRefs(ctx, &pluginv1.CompareGitRefsRequest{
		MountId:    mountID,
		BaseRef:    baseRef,
		HeadRef:    headRef,
		MaxCommits: 50,
	})
	if err != nil {
		return nil, errors.New(pluginsdk.ExtractPluginError(err).GetMessage())
	}
	if resp.GetError() != nil {
		return nil, errors.New(resp.GetError().GetMessage())
	}

	commits := make([]unifiedCommitItem, 0, len(resp.GetCommits()))
	for _, c := range resp.GetCommits() {
		commits = append(commits, convertLocalCommitToUnified(c))
	}
	files := make([]sliceFileChangeItem, 0, len(resp.GetFiles()))
	for _, f := range resp.GetFiles() {
		files = append(files, sliceFileChangeItem{
			ID:           f.GetRelativePath(),
			Path:         f.GetRelativePath(),
			PreviousPath: f.GetPreviousPath(),
			Status:       normalizeGitFileStatus(f.GetStatus()),
			Additions:    int(f.GetAdditions()),
			Deletions:    int(f.GetDeletions()),
			IsBinary:     f.GetIsBinary(),
		})
	}
	return map[string]any{
		"mountId":        resp.GetMountId(),
		"baseRef":        resp.GetBaseRef(),
		"headRef":        resp.GetHeadRef(),
		"aheadCount":     resp.GetAheadCount(),
		"behindCount":    resp.GetBehindCount(),
		"filesTruncated": resp.GetFilesTruncated(),
		"commits":        commits,
		"files":          files,
	}, nil
}

// resolveCommitChanges 优先调用 `host.Git().GetCommitDetail` 进行本地零网络读取，
// 若当前无匹配本地挂载或本地不存在该提交，则平滑回落至 GitHub REST `/commits/<sha>`。
func (p *Plugin) resolveCommitChanges(ctx context.Context, host *pluginsdk.HostClient, target resolvedRepo, sha string) (unifiedCommitItem, []sliceFileChangeItem, bool, error) {
	commitSHA := strings.TrimSpace(sha)
	if commitSHA == "" {
		commitSHA = "HEAD"
	}
	slug := target.Slug()

	if host != nil && target.MountID != "" {
		localResp, lErr := host.Git().GetCommitDetail(ctx, &pluginv1.GetGitCommitDetailRequest{
			MountId:   target.MountID,
			CommitSha: commitSHA,
		})
		if lErr == nil && localResp != nil && localResp.GetError() == nil && localResp.GetCommit() != nil {
			meta := convertLocalCommitToUnified(localResp.GetCommit())
			meta.Body = localResp.GetBody()
			files := make([]sliceFileChangeItem, 0, len(localResp.GetFiles()))
			for i, f := range localResp.GetFiles() {
				patchKey := fmt.Sprintf("commit:%s:diff:%s", meta.Hash, f.GetRelativePath())
				if slug != "" {
					patchKey = fmt.Sprintf("commit:%s@%s:diff:%s", slug, meta.Hash, f.GetRelativePath())
				}
				item := sliceFileChangeItem{
					ID:           f.GetRelativePath(),
					Path:         f.GetRelativePath(),
					PreviousPath: f.GetPreviousPath(),
					Status:       normalizeGitFileStatus(f.GetStatus()),
					Additions:    int(f.GetAdditions()),
					Deletions:    int(f.GetDeletions()),
					IsBinary:     f.GetIsBinary(),
					PatchDataKey: patchKey,
					DiffRef: map[string]any{
						"kind":         "workspace_commit",
						"mountId":      target.MountID,
						"commitHash":   meta.Hash,
						"relativePath": f.GetRelativePath(),
					},
				}
				// 对前 12 个非二进制文件顺带零网络预填本地轻量补丁，令 Sheet 展开首帧即出代码差异。
				if i < 12 && !f.GetIsBinary() {
					if dResp, dErr := host.Git().GetCommitFileDiff(ctx, &pluginv1.GetGitCommitFileDiffRequest{
						MountId:      target.MountID,
						CommitSha:    meta.Hash,
						RelativePath: f.GetRelativePath(),
						MaxBytes:     maxInlinePatchBytes,
					}); dErr == nil && dResp != nil && dResp.GetError() == nil && dResp.GetUnifiedDiff() != "" {
						item.UnifiedDiff = dResp.GetUnifiedDiff()
						item.Patch = dResp.GetUnifiedDiff()
						item.Truncated = dResp.GetTruncated()
					}
				}
				files = append(files, item)
			}
			return meta, files, localResp.GetFilesTruncated(), nil
		}
	}

	if target.Owner == "" || target.Repo == "" {
		return unifiedCommitItem{}, nil, false, errors.New(t(pluginsdk.LocaleFromContext(ctx), "repo.err_not_found", nil))
	}
	if strings.EqualFold(commitSHA, "HEAD") && target.HeadSHA != "" {
		commitSHA = target.HeadSHA
	}
	remote, err := p.fetchCommit(ctx, host, target.Owner, target.Repo, commitSHA)
	if err != nil {
		return unifiedCommitItem{}, nil, false, err
	}
	meta := convertRemoteCommitToUnified(*remote)
	files := make([]sliceFileChangeItem, 0, len(remote.Files))
	for _, f := range remote.Files {
		normStatus := normalizeGitFileStatus(f.Status)
		isBin := f.Patch == "" && f.Additions == 0 && f.Deletions == 0 && f.Changes == 0 && normStatus != "A" && normStatus != "D" && normStatus != "R"
		unified := ensureUnifiedDiffHeader(f.PreviousFilename, f.Filename, normStatus, f.Patch)
		clamped, trunc := clampUnifiedDiffBytes(unified, maxInlinePatchBytes)
		files = append(files, sliceFileChangeItem{
			ID:           f.Filename,
			Path:         f.Filename,
			PreviousPath: f.PreviousFilename,
			Status:       normStatus,
			Additions:    f.Additions,
			Deletions:    f.Deletions,
			IsBinary:     isBin,
			UnifiedDiff:  clamped,
			Patch:        clamped,
			PatchDataKey: fmt.Sprintf("commit:%s@%s:diff:%s", slug, meta.Hash, f.Filename),
			Truncated:    trunc || (f.Patch == "" && !isBin && (f.Additions > 0 || f.Deletions > 0)),
		})
	}
	return meta, files, len(remote.Files) >= maxPRFilesCount, nil
}

func (p *Plugin) resolveCommitSingleFileDiff(ctx context.Context, host *pluginsdk.HostClient, target resolvedRepo, sha, filePath string) (map[string]any, error) {
	commitSHA := strings.TrimSpace(sha)
	if commitSHA == "" {
		commitSHA = "HEAD"
	}

	if host != nil && target.MountID != "" {
		dResp, dErr := host.Git().GetCommitFileDiff(ctx, &pluginv1.GetGitCommitFileDiffRequest{
			MountId:      target.MountID,
			CommitSha:    commitSHA,
			RelativePath: filePath,
			MaxBytes:     maxDiffSliceBytes,
		})
		if dErr == nil && dResp != nil && dResp.GetError() == nil {
			unified, trunc := clampUnifiedDiffBytes(dResp.GetUnifiedDiff(), maxDiffSliceBytes)
			return map[string]any{
				"repo":        target.Slug(),
				"mountId":     target.MountID,
				"sha":         dResp.GetCommitSha(),
				"source":      "local_git",
				"path":        dResp.GetRelativePath(),
				"additions":   dResp.GetAdditions(),
				"deletions":   dResp.GetDeletions(),
				"isBinary":    dResp.GetIsBinary(),
				"unifiedDiff": unified,
				"patch":       unified,
				"truncated":   dResp.GetTruncated() || trunc,
			}, nil
		}
	}

	if target.Owner == "" || target.Repo == "" {
		return nil, errors.New(t(pluginsdk.LocaleFromContext(ctx), "repo.err_not_found", nil))
	}
	remote, err := p.fetchCommit(ctx, host, target.Owner, target.Repo, commitSHA)
	if err != nil {
		return nil, err
	}
	for _, f := range remote.Files {
		if f.Filename == filePath {
			normStatus := normalizeGitFileStatus(f.Status)
			unified := ensureUnifiedDiffHeader(f.PreviousFilename, f.Filename, normStatus, f.Patch)
			unified, trunc := clampUnifiedDiffBytes(unified, maxDiffSliceBytes)
			return map[string]any{
				"repo":         target.Slug(),
				"sha":          remote.SHA,
				"source":       "github_rest",
				"path":         f.Filename,
				"previousPath": f.PreviousFilename,
				"status":       normStatus,
				"additions":    f.Additions,
				"deletions":    f.Deletions,
				"isBinary":     f.Patch == "" && f.Additions == 0 && f.Deletions == 0,
				"unifiedDiff":  unified,
				"patch":        unified,
				"truncated":    trunc,
			}, nil
		}
	}
	return nil, errors.New(t(pluginsdk.LocaleFromContext(ctx), "client.err_not_found", nil))
}

// listUnifiedCommits 优先通过 `host.Git().ListCommits` 读取当前挂载仓库的本地提交历史（含 unpushed 标记），
// 本地无可用挂载或为空时回退至 GitHub REST `/commits`。
func (p *Plugin) listUnifiedCommits(ctx context.Context, host *pluginsdk.HostClient, target resolvedRepo, branchRef string, limit int) ([]unifiedCommitItem, error) {
	if limit <= 0 || limit > 50 {
		limit = 20
	}
	if host != nil && target.MountID != "" {
		lResp, lErr := host.Git().ListCommits(ctx, &pluginv1.ListGitCommitsRequest{
			MountId:   target.MountID,
			BranchRef: strings.TrimSpace(branchRef),
			Limit:     uint32(limit),
		})
		if lErr == nil && lResp != nil && lResp.GetError() == nil && len(lResp.GetCommits()) > 0 {
			out := make([]unifiedCommitItem, 0, len(lResp.GetCommits()))
			for _, c := range lResp.GetCommits() {
				item := convertLocalCommitToUnified(c)
				if !item.Unpushed && target.Slug() != "" {
					item.URL = fmt.Sprintf("https://%s/%s/commit/%s", target.WebHost(), target.Slug(), item.Hash)
				}
				out = append(out, item)
			}
			return out, nil
		}
	}
	if target.Owner == "" || target.Repo == "" {
		return nil, errors.New(t(pluginsdk.LocaleFromContext(ctx), "repo.err_not_found", nil))
	}
	ref := strings.TrimSpace(branchRef)
	if ref == "" {
		ref = target.Branch
	}
	remotes, err := p.fetchRepoCommits(ctx, host, target.Owner, target.Repo, ref, limit)
	if err != nil {
		return nil, err
	}
	out := make([]unifiedCommitItem, 0, len(remotes))
	for _, c := range remotes {
		out = append(out, convertRemoteCommitToUnified(c))
	}
	return out, nil
}

// ==============================
// 切片键解析与 Unified Diff 格式化辅助
// ==============================

func (p *Plugin) parseRepoAndNumberSpec(ctx context.Context, host *pluginsdk.HostClient, loc, spec string) (resolvedRepo, int, error) {
	s := strings.TrimSpace(spec)
	var explicitOwner, explicitRepo, numPart string
	if hashIdx := strings.IndexByte(s, '#'); hashIdx > 0 {
		o, r, ok := splitRepoSlug(s[:hashIdx])
		if !ok {
			return resolvedRepo{}, 0, errors.New(t(loc, "repo.err_invalid_slug", nil))
		}
		explicitOwner, explicitRepo = o, r
		numPart = s[hashIdx+1:]
	} else {
		numPart = s
	}
	num, err := strconv.Atoi(strings.TrimSpace(numPart))
	if err != nil || num <= 0 {
		return resolvedRepo{}, 0, errors.New(t(loc, "view.err_invalid_pr_number", nil))
	}
	target, rErr := p.resolveTargetRepo(ctx, host, explicitOwner, explicitRepo, "")
	if rErr != nil {
		return resolvedRepo{}, 0, rErr
	}
	return target, num, nil
}

func (p *Plugin) parseRepoAndSHASpec(ctx context.Context, host *pluginsdk.HostClient, loc, spec string) (resolvedRepo, string, error) {
	s := strings.TrimSpace(spec)
	var explicitOwner, explicitRepo, shaPart string
	if atIdx := strings.IndexByte(s, '@'); atIdx > 0 {
		o, r, ok := splitRepoSlug(s[:atIdx])
		if !ok {
			return resolvedRepo{}, "", errors.New(t(loc, "repo.err_invalid_slug", nil))
		}
		explicitOwner, explicitRepo = o, r
		shaPart = strings.TrimSpace(s[atIdx+1:])
	} else {
		shaPart = s
	}
	if shaPart == "" {
		return resolvedRepo{}, "", errors.New(t(loc, "tools.err_missing_ref", nil))
	}
	target, rErr := p.resolveTargetRepo(ctx, host, explicitOwner, explicitRepo, "")
	if rErr != nil && explicitOwner == "" {
		// 允许纯本地未关联 GitHub 远端但存在挂载的场景走 host.git@v1。
		if host != nil {
			if sumResp, sErr := host.Git().GetSummary(ctx, &pluginv1.GetGitSummaryRequest{}); sErr == nil && sumResp != nil && sumResp.GetSummary() != nil {
				return resolvedRepo{MountID: sumResp.GetSummary().GetMountId(), Branch: sumResp.GetSummary().GetBranch()}, shaPart, nil
			}
		}
		return resolvedRepo{}, "", rErr
	}
	return target, shaPart, nil
}

func buildPRFileSliceItem(repoSlug string, num int, f ghPRFile, comments []sliceFileCommentItem) sliceFileChangeItem {
	normStatus := normalizeGitFileStatus(f.Status)
	isBin := f.Patch == "" && f.Additions == 0 && f.Deletions == 0 && f.Changes == 0 && normStatus != "A" && normStatus != "D" && normStatus != "R"
	unified := ensureUnifiedDiffHeader(f.PreviousFilename, f.Filename, normStatus, f.Patch)
	inlinePatch, clamped := clampUnifiedDiffBytes(unified, maxInlinePatchBytes)
	truncated := clamped || (f.Patch == "" && !isBin && (f.Additions > 0 || f.Deletions > 0))
	return sliceFileChangeItem{
		ID:           f.Filename,
		Path:         f.Filename,
		PreviousPath: f.PreviousFilename,
		Status:       normStatus,
		Additions:    f.Additions,
		Deletions:    f.Deletions,
		IsBinary:     isBin,
		UnifiedDiff:  inlinePatch,
		Patch:        inlinePatch,
		PatchDataKey: fmt.Sprintf("pr:%s#%d:diff:%s", repoSlug, num, f.Filename),
		Truncated:    truncated,
		CommentCount: len(comments),
		Comments:     comments,
	}
}

func groupReviewCommentsByFile(raw []ghReviewComment) map[string][]sliceFileCommentItem {
	if len(raw) == 0 {
		return nil
	}
	out := make(map[string][]sliceFileCommentItem)
	for _, rc := range raw {
		if strings.TrimSpace(rc.Path) == "" {
			continue
		}
		line := rc.Line
		if line <= 0 {
			line = rc.OriginalLine
		}
		if line <= 0 {
			line = 1
		}
		startLine := rc.StartLine
		if startLine <= 0 {
			startLine = line
		}
		side := "additions"
		if strings.EqualFold(rc.Side, "LEFT") || strings.EqualFold(rc.Side, "deletions") {
			side = "deletions"
		}
		out[rc.Path] = append(out[rc.Path], sliceFileCommentItem{
			ID:        strconv.FormatInt(rc.ID, 10),
			FilePath:  rc.Path,
			Side:      side,
			Line:      line,
			StartLine: startLine,
			EndLine:   line,
			Author:    rc.User.Login,
			CreatedAt: rc.CreatedAt,
			Body:      rc.Body,
			Resolved:  rc.Resolved,
			Outdated:  rc.Outdated,
			ThreadID:  rc.ThreadID,
		})
	}
	return out
}

func normalizeGitFileStatus(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "a", "added":
		return "A"
	case "d", "removed", "deleted":
		return "D"
	case "r", "renamed":
		return "R"
	case "c", "copied":
		return "C"
	default:
		return "M"
	}
}

func ensureUnifiedDiffHeader(prevPath, curPath, status, patch string) string {
	trimmed := strings.TrimSpace(patch)
	if trimmed == "" {
		return ""
	}
	if strings.HasPrefix(trimmed, "diff --git ") || strings.HasPrefix(trimmed, "--- ") {
		return patch
	}
	oldFile := "a/" + curPath
	newFile := "b/" + curPath
	if prevPath != "" {
		oldFile = "a/" + prevPath
	}
	switch status {
	case "A":
		oldFile = "/dev/null"
	case "D":
		newFile = "/dev/null"
	}
	headPathA := curPath
	if prevPath != "" {
		headPathA = prevPath
	}
	return fmt.Sprintf("diff --git a/%s b/%s\n--- %s\n+++ %s\n%s", headPathA, curPath, oldFile, newFile, patch)
}

func clampUnifiedDiffBytes(diff string, maxBytes int) (string, bool) {
	if maxBytes <= 0 || len(diff) <= maxBytes {
		return diff, false
	}
	cut := diff[:maxBytes]
	if nl := strings.LastIndexByte(cut, '\n'); nl > maxBytes/2 {
		cut = cut[:nl+1]
	}
	return cut, true
}

func extractSingleFileFromUnifiedDiff(fullDiff, targetPath string) string {
	sections := strings.Split(fullDiff, "diff --git ")
	needle := " b/" + targetPath + "\n"
	for _, sec := range sections {
		if sec == "" {
			continue
		}
		if strings.Contains(sec, needle) || strings.HasPrefix(sec, "a/"+targetPath+" b/"+targetPath) {
			return "diff --git " + sec
		}
	}
	return ""
}

func convertLocalCommitToUnified(c *pluginv1.PluginGitCommitSummary) unifiedCommitItem {
	if c == nil {
		return unifiedCommitItem{Source: "local_git"}
	}
	short := c.GetShortHash()
	if short == "" && len(c.GetHash()) >= 7 {
		short = c.GetHash()[:7]
	}
	dateStr := ""
	if c.GetAuthorTimeUnix() > 0 {
		dateStr = time.Unix(c.GetAuthorTimeUnix(), 0).UTC().Format("2006-01-02")
	}
	return unifiedCommitItem{
		Hash:              c.GetHash(),
		ShortHash:         short,
		ParentHashes:      append([]string(nil), c.GetParentHashes()...),
		Subject:           c.GetSubject(),
		AuthorName:        c.GetAuthorName(),
		AuthorTimeUnix:    c.GetAuthorTimeUnix(),
		Date:              dateStr,
		Refs:              append([]string(nil), c.GetRefs()...),
		IsHead:            c.GetIsHead(),
		Unpushed:          c.GetUnpushed(),
		ChangedFilesCount: int(c.GetChangedFilesCount()),
		Additions:         int(c.GetAdditions()),
		Deletions:         int(c.GetDeletions()),
		Source:            "local_git",
	}
}

func convertRemoteCommitToUnified(c ghCommitDetail) unifiedCommitItem {
	short := c.SHA
	if len(short) > 7 {
		short = short[:7]
	}
	parents := make([]string, 0, len(c.Parents))
	for _, p := range c.Parents {
		if p.SHA != "" {
			parents = append(parents, p.SHA)
		}
	}
	subject := firstLine(c.Commit.Message)
	authorName := strings.TrimSpace(c.Commit.Author.Name)
	if authorName == "" {
		authorName = c.Author.Login
	}
	var unixSec int64
	if ts, err := time.Parse(time.RFC3339, strings.TrimSpace(c.Commit.Author.Date)); err == nil {
		unixSec = ts.Unix()
	}
	return unifiedCommitItem{
		Hash:              c.SHA,
		ShortHash:         short,
		ParentHashes:      parents,
		Subject:           subject,
		Body:              c.Commit.Message,
		AuthorName:        authorName,
		AuthorLogin:       c.Author.Login,
		AuthorTimeUnix:    unixSec,
		Date:              shortISODate(c.Commit.Author.Date),
		ChangedFilesCount: len(c.Files),
		Additions:         c.Stats.Additions,
		Deletions:         c.Stats.Deletions,
		URL:               c.HTMLURL,
		Source:            "github_rest",
	}
}
