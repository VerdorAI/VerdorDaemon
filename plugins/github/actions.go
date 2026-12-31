package github

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// GitHub Actions 流水线拓扑、步骤与实时日志（design/0078）
// ==============================

const (
	maxWorkflowRunsPerPR     = 8
	workflowFetchConcurrency = 4
	maxActionLogBytes        = 256 * 1024 // 单次返回至前端的日志字节预算上限（256 KiB）
	actionLogHeadKeepBytes   = 24 * 1024  // 超长日志保留开头环境初始化片段（24 KiB）
	activeJobLogPollMs       = 5000       // 运行中任务实时步骤与日志轮询节拍（5s）
	maxCachedWorkflowYAMLs   = 128        // 不可变 commit SHA 维度缓存的 workflow YAML 上限
	maxCachedJobLogs         = 32         // 已归档不可变任务日志内存缓存上限
	maxNegCheckCacheEntries  = 256        // 外部 CheckRun / 不可用端点有界负缓存上限
	jobLogArchiveGraceWindow = 45 * time.Second
)

func isFullCommitSHA(ref string) bool {
	if len(ref) != 40 {
		return false
	}
	for i := 0; i < len(ref); i++ {
		c := ref[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

type ghWorkflowRun struct {
	ID              int64  `json:"id"`
	WorkflowID      int64  `json:"workflow_id"`
	Name            string `json:"name"`
	DisplayTitle    string `json:"display_title,omitempty"`
	Path            string `json:"path"`
	Event           string `json:"event"`
	Status          string `json:"status"`
	Conclusion      string `json:"conclusion"`
	RunNumber       int    `json:"run_number"`
	RunAttempt      int    `json:"run_attempt"`
	HTMLURL         string `json:"html_url"`
	HeadBranch      string `json:"head_branch,omitempty"`
	HeadSHA         string `json:"head_sha"`
	Actor           ghUser `json:"actor,omitempty"`
	TriggeringActor ghUser `json:"triggering_actor,omitempty"`
	CreatedAt       string `json:"created_at"`
	UpdatedAt       string `json:"updated_at"`
	RunStartedAt    string `json:"run_started_at"`
}

type ghWorkflowRunsResp struct {
	TotalCount   int             `json:"total_count"`
	WorkflowRuns []ghWorkflowRun `json:"workflow_runs"`
}

type ghActionStep struct {
	Name        string `json:"name"`
	Status      string `json:"status"`
	Conclusion  string `json:"conclusion"`
	Number      int    `json:"number"`
	StartedAt   string `json:"started_at"`
	CompletedAt string `json:"completed_at"`
}

type ghActionJob struct {
	ID           int64          `json:"id"`
	RunID        int64          `json:"run_id"`
	WorkflowName string         `json:"workflow_name"`
	Name         string         `json:"name"`
	Status       string         `json:"status"`
	Conclusion   string         `json:"conclusion"`
	StartedAt    string         `json:"started_at"`
	CompletedAt  string         `json:"completed_at"`
	HTMLURL      string         `json:"html_url"`
	RunnerName   string         `json:"runner_name"`
	Labels       []string       `json:"labels"`
	Steps        []ghActionStep `json:"steps"`
}

type ghActionJobsResp struct {
	TotalCount int           `json:"total_count"`
	Jobs       []ghActionJob `json:"jobs"`
}

type ghCheckAnnotation struct {
	Path            string `json:"path"`
	StartLine       int    `json:"start_line"`
	EndLine         int    `json:"end_line"`
	AnnotationLevel string `json:"annotation_level"`
	Title           string `json:"title"`
	Message         string `json:"message"`
	RawDetails      string `json:"raw_details"`
}

type ghContentFileResp struct {
	Encoding string `json:"encoding"`
	Content  string `json:"content"`
}

// sliceCheckStep 为单个 Action Job 内某个执行步骤的结构化快照。
type sliceCheckStep struct {
	Number      int    `json:"number"`
	Name        string `json:"name"`
	Status      string `json:"status"`
	Conclusion  string `json:"conclusion,omitempty"`
	StartedAt   string `json:"startedAt,omitempty"`
	CompletedAt string `json:"completedAt,omitempty"`
	Duration    string `json:"duration,omitempty"`
	DurationMs  int64  `json:"durationMs,omitempty"`
}

// sliceCheckAnnotation 为检查运行上报的文件行级标注（错误/警告/说明）。
type sliceCheckAnnotation struct {
	Path       string `json:"path,omitempty"`
	StartLine  int    `json:"startLine,omitempty"`
	EndLine    int    `json:"endLine,omitempty"`
	Level      string `json:"level"`
	Title      string `json:"title,omitempty"`
	Message    string `json:"message"`
	RawDetails string `json:"rawDetails,omitempty"`
}

// sliceWorkflowNode 为兼容旧 `checks[]` 字段且扩展流水线 DAG 与步骤摘要的统一节点契约。
type sliceWorkflowNode struct {
	ID              string           `json:"id"`
	JobID           int64            `json:"jobId,omitempty"`
	CheckRunID      int64            `json:"checkRunId,omitempty"`
	RunID           int64            `json:"runId,omitempty"`
	WorkflowName    string           `json:"workflowName,omitempty"`
	WorkflowPath    string           `json:"workflowPath,omitempty"`
	JobKey          string           `json:"jobKey,omitempty"`
	Name            string           `json:"name"`
	Status          string           `json:"status"`
	Conclusion      string           `json:"conclusion,omitempty"`
	HTMLURL         string           `json:"html_url,omitempty"`
	DetailsURL      string           `json:"detailsUrl,omitempty"`
	URL             string           `json:"url,omitempty"`
	StartedAt       string           `json:"startedAt,omitempty"`
	CompletedAt     string           `json:"completedAt,omitempty"`
	Duration        string           `json:"duration,omitempty"`
	DurationMs      int64            `json:"durationMs,omitempty"`
	Summary         string           `json:"summary,omitempty"`
	RunnerName      string           `json:"runnerName,omitempty"`
	Labels          []string         `json:"labels,omitempty"`
	AppName         string           `json:"appName,omitempty"`
	AppSlug         string           `json:"appSlug,omitempty"`
	IsActionsJob    bool             `json:"isActionsJob,omitempty"`
	DependsOn       []string         `json:"dependsOn,omitempty"`
	Steps           []sliceCheckStep `json:"steps,omitempty"`
	StepsCompleted  int              `json:"stepsCompleted,omitempty"`
	StepsTotal      int              `json:"stepsTotal,omitempty"`
	CurrentStepName string           `json:"currentStepName,omitempty"`
}

// sliceWorkflowPipeline 描述单个 Workflow Run（或外部检查组）的完整执行图泳道。
type sliceWorkflowPipeline struct {
	ID         string              `json:"id"`
	RunID      int64               `json:"runId,omitempty"`
	Name       string              `json:"name"`
	Path       string              `json:"path,omitempty"`
	Event      string              `json:"event,omitempty"`
	RunNumber  int                 `json:"runNumber,omitempty"`
	RunAttempt int                 `json:"runAttempt,omitempty"`
	Status     string              `json:"status"`
	Conclusion string              `json:"conclusion,omitempty"`
	HTMLURL    string              `json:"htmlUrl,omitempty"`
	CreatedAt  string              `json:"createdAt,omitempty"`
	UpdatedAt  string              `json:"updatedAt,omitempty"`
	Duration   string              `json:"duration,omitempty"`
	IsExternal bool                `json:"isExternal,omitempty"`
	Jobs       []sliceWorkflowNode `json:"jobs"`
}

type parsedYAMLWorkflowJob struct {
	Key   string
	Name  string
	Needs []string
}

// ==============================
// GitHub Actions REST 拉取辅助
// ==============================

func (p *Plugin) fetchWorkflowRunsForSHA(ctx context.Context, host *pluginsdk.HostClient, owner, repo, sha string) ([]ghWorkflowRun, error) {
	if strings.TrimSpace(sha) == "" {
		return nil, nil
	}
	q := url.Values{}
	q.Set("head_sha", sha)
	q.Set("per_page", "30")
	var resp ghWorkflowRunsResp
	if err := p.githubGetPath(ctx, host, buildRepoPath(owner, repo, "/actions/runs", q), &resp); err != nil {
		return nil, err
	}
	return resp.WorkflowRuns, nil
}

type workflowRunListOpts struct {
	Actor   string
	Branch  string
	Event   string
	Status  string
	PerPage int
}

func (p *Plugin) fetchRepoWorkflowRuns(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, opts workflowRunListOpts) ([]ghWorkflowRun, int, error) {
	perPage := opts.PerPage
	if perPage <= 0 || perPage > 100 {
		perPage = 30
	}
	q := url.Values{}
	q.Set("per_page", strconv.Itoa(perPage))
	if strings.TrimSpace(opts.Actor) != "" {
		q.Set("actor", strings.TrimSpace(opts.Actor))
	}
	if strings.TrimSpace(opts.Branch) != "" {
		q.Set("branch", strings.TrimSpace(opts.Branch))
	}
	if strings.TrimSpace(opts.Event) != "" {
		q.Set("event", strings.TrimSpace(opts.Event))
	}
	if strings.TrimSpace(opts.Status) != "" {
		q.Set("status", strings.TrimSpace(opts.Status))
	}
	var resp ghWorkflowRunsResp
	if err := p.githubGetPath(ctx, host, buildRepoPath(owner, repo, "/actions/runs", q), &resp); err != nil {
		return nil, 0, err
	}
	return resp.WorkflowRuns, resp.TotalCount, nil
}

func (p *Plugin) fetchSingleWorkflowRun(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, runID int64) (*ghWorkflowRun, error) {
	if runID <= 0 {
		return nil, errors.New("invalid workflow run id")
	}
	var run ghWorkflowRun
	if err := p.githubGetPath(ctx, host, buildRepoPath(owner, repo, fmt.Sprintf("/actions/runs/%d", runID), nil), &run); err != nil {
		return nil, err
	}
	return &run, nil
}

func (p *Plugin) fetchWorkflowRunJobs(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, runID int64) ([]ghActionJob, error) {
	if runID <= 0 {
		return nil, nil
	}
	q := url.Values{}
	q.Set("per_page", "100")
	var resp ghActionJobsResp
	if err := p.githubGetPath(ctx, host, buildRepoPath(owner, repo, fmt.Sprintf("/actions/runs/%d/jobs", runID), q), &resp); err != nil {
		return nil, err
	}
	return resp.Jobs, nil
}

func (p *Plugin) fetchActionJobDetail(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, jobID int64) (*ghActionJob, error) {
	if jobID <= 0 {
		return nil, errors.New("invalid job id")
	}
	var job ghActionJob
	if err := p.githubGetPath(ctx, host, buildRepoPath(owner, repo, fmt.Sprintf("/actions/jobs/%d", jobID), nil), &job); err != nil {
		return nil, err
	}
	return &job, nil
}

func (p *Plugin) fetchSingleCheckRun(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, checkRunID int64) (*ghCheckRun, error) {
	if checkRunID <= 0 {
		return nil, errors.New("invalid check run id")
	}
	var cr ghCheckRun
	if err := p.githubGetPath(ctx, host, buildRepoPath(owner, repo, fmt.Sprintf("/check-runs/%d", checkRunID), nil), &cr); err != nil {
		return nil, err
	}
	return &cr, nil
}

func (p *Plugin) fetchCheckRunAnnotations(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, checkRunID int64) ([]ghCheckAnnotation, error) {
	if checkRunID <= 0 {
		return nil, nil
	}
	q := url.Values{}
	q.Set("per_page", "50")
	var out []ghCheckAnnotation
	if err := p.githubGetPath(ctx, host, buildRepoPath(owner, repo, fmt.Sprintf("/check-runs/%d/annotations", checkRunID), q), &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (p *Plugin) fetchWorkflowYAMLJobs(ctx context.Context, host *pluginsdk.HostClient, owner, repo, workflowPath, ref string) []parsedYAMLWorkflowJob {
	cleanPath := strings.TrimPrefix(strings.TrimSpace(workflowPath), "/")
	if cleanPath == "" || strings.Contains(cleanPath, "..") || strings.Contains(cleanPath, "@") {
		return nil
	}
	cleanRef := strings.TrimSpace(ref)
	// 仅对完整 40 位十六进制 commit SHA 视为不可变对象，避免 7+ 位纯数字/十六进制分支名被误永久缓存。
	immutableRef := isFullCommitSHA(cleanRef)
	yamlCacheKey := ""
	if immutableRef && p != nil {
		rawTok, hasTok := p.readToken(ctx, host)
		ghHost := p.resolveGitHubHost(ctx, host)
		yamlCacheKey = strings.ToLower(ghHost) + "|" + tokenCacheFingerprint(rawTok, hasTok) + "|" +
			strings.ToLower(owner) + "/" + strings.ToLower(repo) + "|" +
			cleanPath + "|" + strings.ToLower(cleanRef)
		p.mu.Lock()
		if cached, ok := p.workflowYAMLCache[yamlCacheKey]; ok {
			p.mu.Unlock()
			return append([]parsedYAMLWorkflowJob(nil), cached...)
		}
		p.mu.Unlock()
	}

	// 避免把不可变 workflow YAML 请求混入轮询探针依赖表，并关闭条件穿透以复用 30s 软缓存与 304。
	fetchCtx := withoutConditionalRevalidate(withoutHTTPProbeTracker(ctx))
	segs := strings.Split(cleanPath, "/")
	escaped := make([]string, 0, len(segs))
	for _, s := range segs {
		if s == "" {
			continue
		}
		escaped = append(escaped, url.PathEscape(s))
	}
	if len(escaped) == 0 {
		return nil
	}
	q := url.Values{}
	if cleanRef != "" {
		q.Set("ref", cleanRef)
	}
	var fileResp ghContentFileResp
	if err := p.githubGetPath(fetchCtx, host, buildRepoPath(owner, repo, "/contents/"+strings.Join(escaped, "/"), q), &fileResp); err != nil {
		// 若该 commit SHA 下工作流文件返回确定性 404（如 pull_request_target 仅在基线分支存在），写入不可变空负缓存，
		// 杜绝 15s 活跃轮询持续重打 404 消耗主配额（429/5xx 等瞬态错误不入负缓存）。
		var apiErr *githubAPIError
		if immutableRef && p != nil && yamlCacheKey != "" && errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusNotFound {
			p.storeWorkflowYAMLCache(yamlCacheKey, []parsedYAMLWorkflowJob{})
		}
		return nil
	}
	if !strings.EqualFold(strings.TrimSpace(fileResp.Encoding), "base64") || strings.TrimSpace(fileResp.Content) == "" {
		return nil
	}
	cleaned := strings.NewReplacer("\n", "", "\r", "", " ", "").Replace(fileResp.Content)
	decoded, err := base64.StdEncoding.DecodeString(cleaned)
	if err != nil || len(decoded) == 0 {
		return nil
	}
	parsed := parseWorkflowYAMLJobs(string(decoded))
	if immutableRef && p != nil && yamlCacheKey != "" {
		p.storeWorkflowYAMLCache(yamlCacheKey, parsed)
	}
	return append([]parsedYAMLWorkflowJob(nil), parsed...)
}

func (p *Plugin) storeWorkflowYAMLCache(key string, jobs []parsedYAMLWorkflowJob) {
	if p == nil || key == "" {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.workflowYAMLCache == nil {
		p.workflowYAMLCache = make(map[string][]parsedYAMLWorkflowJob)
	}
	if _, exists := p.workflowYAMLCache[key]; !exists && len(p.workflowYAMLCache) >= maxCachedWorkflowYAMLs {
		for k := range p.workflowYAMLCache {
			delete(p.workflowYAMLCache, k)
			break
		}
	}
	p.workflowYAMLCache[key] = append([]parsedYAMLWorkflowJob(nil), jobs...)
}

func (p *Plugin) fetchActionJobLog(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, jobID int64) (int, string, bool, int, error) {
	if jobID <= 0 {
		return 0, "", false, 0, errors.New("invalid job id")
	}
	logCacheKey := ""
	if p != nil {
		rawTok, hasTok := p.readToken(ctx, host)
		ghHost := p.resolveGitHubHost(ctx, host)
		logCacheKey = strings.ToLower(ghHost) + "|" + tokenCacheFingerprint(rawTok, hasTok) + "|" +
			strings.ToLower(owner) + "/" + strings.ToLower(repo) + "|" + strconv.FormatInt(jobID, 10)
		p.mu.Lock()
		if cached, ok := p.completedJobLogCache[logCacheKey]; ok {
			p.mu.Unlock()
			return http.StatusOK, cached.rawLog, cached.truncated, cached.totalBytes, nil
		}
		p.mu.Unlock()
	}

	apiPath := fmt.Sprintf("/repos/%s/%s/actions/jobs/%d/logs", url.PathEscape(owner), url.PathEscape(repo), jobID)
	code, body, _, err := p.githubRawRequest(ctx, host, http.MethodGet, apiPath, map[string]string{
		"Accept": "application/vnd.github+json",
	}, nil, 0)
	if err != nil {
		return code, "", false, 0, err
	}
	raw := strings.TrimPrefix(string(body), "\xef\xbb\xbf")
	raw = strings.ReplaceAll(raw, "\r\n", "\n")
	raw = strings.ReplaceAll(raw, "\r", "\n")
	totalBytes := len(raw)
	clipped, truncated := clipActionLogTailPreservingHead(raw, maxActionLogBytes, actionLogHeadKeepBytes)
	if p != nil && logCacheKey != "" && code == http.StatusOK && len(clipped) > 0 {
		p.mu.Lock()
		if p.completedJobLogCache == nil {
			p.completedJobLogCache = make(map[string]cachedActionJobLog)
		}
		if _, exists := p.completedJobLogCache[logCacheKey]; !exists && len(p.completedJobLogCache) >= maxCachedJobLogs {
			for k := range p.completedJobLogCache {
				delete(p.completedJobLogCache, k)
				break
			}
		}
		p.completedJobLogCache[logCacheKey] = cachedActionJobLog{
			rawLog:     clipped,
			truncated:  truncated,
			totalBytes: totalBytes,
		}
		p.mu.Unlock()
	}
	return code, clipped, truncated, totalBytes, nil
}

// ==============================
// 零依赖 GitHub Actions Workflow YAML `jobs:` / `needs:` 解析器
// ==============================

// parseWorkflowYAMLJobs 零第三方依赖解析标准 GitHub Actions `.github/workflows/*.yml` 中的 `jobs:` 定义，
// 精准提取每个 job 的 key、`name` 与 `needs`（兼容标量、行内数组 `[a, b]` 及多行块列表 `- a`）。
func parseWorkflowYAMLJobs(raw string) []parsedYAMLWorkflowJob {
	normalized := strings.ReplaceAll(strings.ReplaceAll(raw, "\r\n", "\n"), "\r", "\n")
	lines := strings.Split(normalized, "\n")

	var (
		inJobs       bool
		jobsIndent   = -1
		jobIndent    = -1
		fieldIndent  = -1
		inNeedsBlock bool
		needsIndent  = -1
		inFlowNeeds  bool
		flowBuf      strings.Builder
		current      *parsedYAMLWorkflowJob
		jobs         []parsedYAMLWorkflowJob
	)

	flushCurrent := func() {
		if current != nil && current.Key != "" {
			jobs = append(jobs, *current)
		}
		current = nil
		fieldIndent = -1
		inNeedsBlock = false
		needsIndent = -1
		inFlowNeeds = false
		flowBuf.Reset()
	}

	for _, rawLine := range lines {
		line := stripYAMLInlineComment(rawLine)
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		indent := countLeadingSpaces(line)

		if inFlowNeeds {
			flowBuf.WriteString(" ")
			flowBuf.WriteString(trimmed)
			if strings.Contains(trimmed, "]") {
				inFlowNeeds = false
				if current != nil {
					current.Needs = appendUniqueStrings(current.Needs, parseYAMLFlowNeeds(flowBuf.String())...)
				}
				flowBuf.Reset()
			}
			continue
		}

		if !inJobs {
			if indent == 0 && (trimmed == "jobs:" || strings.HasPrefix(trimmed, "jobs:")) {
				inJobs = true
				jobsIndent = indent
			}
			continue
		}

		// 回到顶层非 jobs 区块，结束解析。
		if indent <= jobsIndent {
			flushCurrent()
			inJobs = false
			continue
		}

		if inNeedsBlock {
			if indent > needsIndent || (indent == needsIndent && strings.HasPrefix(trimmed, "-")) {
				if strings.HasPrefix(trimmed, "-") {
					item := unquoteYAMLScalar(strings.TrimSpace(strings.TrimPrefix(trimmed, "-")))
					if item != "" && current != nil {
						current.Needs = appendUniqueStrings(current.Needs, item)
					}
					continue
				}
			}
			inNeedsBlock = false
			needsIndent = -1
		}

		if jobIndent < 0 {
			jobIndent = indent
		}

		// 新 job 定义行（如 `  build-app:`）。
		if indent == jobIndent && strings.HasSuffix(trimmed, ":") && !strings.HasPrefix(trimmed, "-") {
			key := unquoteYAMLScalar(strings.TrimSpace(strings.TrimSuffix(trimmed, ":")))
			if key != "" {
				flushCurrent()
				current = &parsedYAMLWorkflowJob{Key: key}
			}
			continue
		}

		if current == nil || indent <= jobIndent {
			continue
		}
		if fieldIndent < 0 {
			fieldIndent = indent
		}
		// 仅关注 job 直属字段（避免误读 steps/strategy 内部同名 `name:` 字段）。
		if indent != fieldIndent {
			continue
		}

		colonIdx := strings.IndexByte(trimmed, ':')
		if colonIdx <= 0 {
			continue
		}
		fieldKey := strings.TrimSpace(trimmed[:colonIdx])
		fieldVal := strings.TrimSpace(trimmed[colonIdx+1:])

		switch fieldKey {
		case "name":
			if val := unquoteYAMLScalar(fieldVal); val != "" {
				current.Name = val
			}
		case "needs":
			if fieldVal == "" {
				inNeedsBlock = true
				needsIndent = indent
			} else if strings.HasPrefix(fieldVal, "[") {
				if strings.Contains(fieldVal, "]") {
					current.Needs = appendUniqueStrings(current.Needs, parseYAMLFlowNeeds(fieldVal)...)
				} else {
					inFlowNeeds = true
					flowBuf.Reset()
					flowBuf.WriteString(fieldVal)
				}
			} else {
				if val := unquoteYAMLScalar(fieldVal); val != "" {
					current.Needs = appendUniqueStrings(current.Needs, val)
				}
			}
		}
	}
	flushCurrent()
	return jobs
}

func countLeadingSpaces(s string) int {
	n := 0
	for i := 0; i < len(s); i++ {
		if s[i] == ' ' {
			n++
		} else if s[i] == '\t' {
			n += 2
		} else {
			break
		}
	}
	return n
}

func stripYAMLInlineComment(s string) string {
	inSingle := false
	inDouble := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if ch == '\'' && !inDouble {
			inSingle = !inSingle
		} else if ch == '"' && !inSingle {
			if i == 0 || s[i-1] != '\\' {
				inDouble = !inDouble
			}
		} else if ch == '#' && !inSingle && !inDouble {
			if i == 0 || s[i-1] == ' ' || s[i-1] == '\t' {
				return s[:i]
			}
		}
	}
	return s
}

func unquoteYAMLScalar(s string) string {
	trimmed := strings.TrimSpace(s)
	if len(trimmed) >= 2 {
		if (trimmed[0] == '"' && trimmed[len(trimmed)-1] == '"') ||
			(trimmed[0] == '\'' && trimmed[len(trimmed)-1] == '\'') {
			return strings.TrimSpace(trimmed[1 : len(trimmed)-1])
		}
	}
	return trimmed
}

func parseYAMLFlowNeeds(raw string) []string {
	start := strings.IndexByte(raw, '[')
	end := strings.LastIndexByte(raw, ']')
	if start < 0 || end <= start {
		return nil
	}
	inner := raw[start+1 : end]
	parts := strings.Split(inner, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if v := unquoteYAMLScalar(part); v != "" {
			out = append(out, v)
		}
	}
	return out
}

func appendUniqueStrings(dst []string, items ...string) []string {
	for _, it := range items {
		clean := strings.TrimSpace(it)
		if clean == "" {
			continue
		}
		dup := false
		for _, ex := range dst {
			if ex == clean {
				dup = true
				break
			}
		}
		if !dup {
			dst = append(dst, clean)
		}
	}
	return dst
}

// resolveWorkflowJobDependencies 将 YAML jobKey `needs` 映射至实际运行态 `sliceWorkflowNode.ID`（完整兼容 matrix 展开与可复用工作流前缀）。
func resolveWorkflowJobDependencies(nodes []sliceWorkflowNode, yamlJobs []parsedYAMLWorkflowJob) {
	if len(nodes) == 0 || len(yamlJobs) == 0 {
		return
	}
	yamlByLowerKey := make(map[string]parsedYAMLWorkflowJob, len(yamlJobs))
	for _, yj := range yamlJobs {
		yamlByLowerKey[strings.ToLower(yj.Key)] = yj
	}

	// 第一步：将每个运行态 Job 匹配回对应的 YAML jobKey。
	idsByYAMLKey := make(map[string][]string, len(yamlJobs))
	for i := range nodes {
		matchedKey := matchRuntimeJobToYAMLKey(nodes[i].Name, yamlJobs)
		if matchedKey == "" {
			continue
		}
		nodes[i].JobKey = matchedKey
		lk := strings.ToLower(matchedKey)
		idsByYAMLKey[lk] = appendUniqueStrings(idsByYAMLKey[lk], nodes[i].ID)
	}

	// 第二步：为每个匹配到的节点展开 dependsOn（引用运行态上游节点 ID）。
	for i := range nodes {
		if nodes[i].JobKey == "" {
			continue
		}
		yj, ok := yamlByLowerKey[strings.ToLower(nodes[i].JobKey)]
		if !ok || len(yj.Needs) == 0 {
			continue
		}
		var deps []string
		for _, needKey := range yj.Needs {
			upstreamIDs := idsByYAMLKey[strings.ToLower(strings.TrimSpace(needKey))]
			for _, uid := range upstreamIDs {
				if uid != "" && uid != nodes[i].ID {
					deps = appendUniqueStrings(deps, uid)
				}
			}
		}
		if len(deps) > 0 {
			nodes[i].DependsOn = deps
		}
	}
}

func matchRuntimeJobToYAMLKey(runtimeName string, yamlJobs []parsedYAMLWorkflowJob) string {
	rn := strings.TrimSpace(runtimeName)
	if rn == "" {
		return ""
	}
	lowerRN := strings.ToLower(rn)

	// 1. 精确匹配 jobKey 或静态 name。
	for _, yj := range yamlJobs {
		if strings.EqualFold(yj.Key, rn) || (yj.Name != "" && strings.EqualFold(yj.Name, rn)) {
			return yj.Key
		}
	}

	// 2. 兼容 matrix 展开（`jobName (ubuntu-latest, go1.26)`）与 reusable workflow（`caller / callee`）。
	basePrefix := rn
	if idx := strings.Index(basePrefix, " ("); idx > 0 {
		basePrefix = strings.TrimSpace(basePrefix[:idx])
	}
	slashPrefix := ""
	if idx := strings.Index(rn, " / "); idx > 0 {
		slashPrefix = strings.TrimSpace(rn[:idx])
	}
	for _, yj := range yamlJobs {
		if strings.EqualFold(yj.Key, basePrefix) || (yj.Name != "" && strings.EqualFold(yj.Name, basePrefix)) {
			return yj.Key
		}
		if slashPrefix != "" && (strings.EqualFold(yj.Key, slashPrefix) || (yj.Name != "" && strings.EqualFold(yj.Name, slashPrefix))) {
			return yj.Key
		}
	}

	// 3. 兼容含 `${{ ... }}` 模板表达式的动态 `name:`（匹配模板前的最长静态前缀）。
	bestKey := ""
	bestLen := 0
	for _, yj := range yamlJobs {
		if yj.Name == "" || !strings.Contains(yj.Name, "${{") {
			continue
		}
		staticPrefix := strings.ToLower(strings.TrimSpace(yj.Name[:strings.Index(yj.Name, "${{")]))
		if len(staticPrefix) >= 2 && strings.HasPrefix(lowerRN, staticPrefix) && len(staticPrefix) > bestLen {
			bestKey = yj.Key
			bestLen = len(staticPrefix)
		}
	}
	return bestKey
}

// ==============================
// 聚合 PR 检查流水线切片与单任务实时日志切片
// ==============================

func (p *Plugin) queryPRChecksRichSlice(ctx context.Context, host *pluginsdk.HostClient, loc string, target resolvedRepo, num int) (any, *cachedSliceSnapshot, error) {
	pr, pErr := p.fetchPullRequest(ctx, host, target.Owner, target.Repo, num)
	if pErr != nil {
		return nil, nil, pErr
	}
	ref := strings.TrimSpace(pr.Head.SHA)
	if ref == "" {
		ref = strings.TrimSpace(pr.Head.Ref)
	}

	var (
		rawChecks      []ghCheckRun
		checksDegraded bool
		wfRuns         []ghWorkflowRun
		wg             sync.WaitGroup
	)
	if ref != "" {
		wg.Add(2)
		go func() {
			defer wg.Done()
			runs, rErr := p.fetchCheckRuns(ctx, host, target.Owner, target.Repo, ref)
			if rErr != nil {
				var apiErr *githubAPIError
				if errors.As(rErr, &apiErr) && apiErr.StatusCode == http.StatusForbidden && apiErr.RateLimit != "0" {
					checksDegraded = true
				}
				return
			}
			if runs != nil {
				rawChecks = runs.CheckRuns
			}
		}()
		go func() {
			defer wg.Done()
			// workflow runs 为增强流水线拓扑数据，受权限/匿名限制失败时静默降级至 check-runs。
			runs, rErr := p.fetchWorkflowRunsForSHA(withoutHTTPProbeTracker(ctx), host, target.Owner, target.Repo, ref)
			if rErr == nil {
				wfRuns = runs
			}
		}()
		wg.Wait()
	}

	// 按 workflow 去重，仅保留同一 workflow 最新一次尝试/运行，并上限 8 条。
	latestRuns := deduplicateLatestWorkflowRuns(wfRuns, maxWorkflowRunsPerPR)

	checkByID := make(map[int64]ghCheckRun, len(rawChecks))
	for _, cr := range rawChecks {
		if cr.ID > 0 {
			checkByID[cr.ID] = cr
		}
	}

	type runDetailResult struct {
		run      ghWorkflowRun
		jobs     []ghActionJob
		yamlJobs []parsedYAMLWorkflowJob
	}
	runDetails := make([]runDetailResult, len(latestRuns))
	if len(latestRuns) > 0 {
		sem := make(chan struct{}, workflowFetchConcurrency)
		var runWG sync.WaitGroup
		for i, run := range latestRuns {
			runWG.Add(1)
			go func(idx int, wr ghWorkflowRun) {
				defer runWG.Done()
				sem <- struct{}{}
				defer func() { <-sem }()

				var (
					jobs     []ghActionJob
					yamlJobs []parsedYAMLWorkflowJob
					innerWG  sync.WaitGroup
				)
				innerWG.Add(2)
				go func() {
					defer innerWG.Done()
					jobCtx := withoutHTTPProbeTracker(ctx)
					if !isCheckStatusActive(wr.Status) {
						// 同 SHA 下已终态的兄弟工作流直接复用 30s 软缓存，避免 15s 活跃轮询重复探测已完成泳道。
						jobCtx = withoutConditionalRevalidate(jobCtx)
					}
					if j, jErr := p.fetchWorkflowRunJobs(jobCtx, host, target.Owner, target.Repo, wr.ID); jErr == nil {
						jobs = j
					}
				}()
				go func() {
					defer innerWG.Done()
					yamlJobs = p.fetchWorkflowYAMLJobs(ctx, host, target.Owner, target.Repo, wr.Path, ref)
				}()
				innerWG.Wait()
				runDetails[idx] = runDetailResult{
					run:      wr,
					jobs:     jobs,
					yamlJobs: yamlJobs,
				}
			}(i, run)
		}
		runWG.Wait()
	}

	matchedCheckIDs := make(map[int64]struct{}, len(rawChecks))
	workflows := make([]sliceWorkflowPipeline, 0, len(runDetails)+1)
	allNodes := make([]sliceWorkflowNode, 0, len(rawChecks)+8)
	hasActive := false

	for _, rd := range runDetails {
		wfName := firstNonEmpty(strings.TrimSpace(rd.run.Name), workflowBasename(rd.run.Path), fmt.Sprintf("Workflow #%d", rd.run.RunNumber))
		wfStatus := strings.ToLower(strings.TrimSpace(rd.run.Status))
		wfConclusion := strings.ToLower(strings.TrimSpace(rd.run.Conclusion))
		wfDur := formatDurationRange(firstNonEmpty(rd.run.RunStartedAt, rd.run.CreatedAt), rd.run.UpdatedAt, isCheckStatusActive(wfStatus))

		if len(rd.jobs) == 0 {
			// 保留 0 Job 的 startup_failure / queued / waiting 工作流，防止启动失败或排队中工作流被整条吞掉。
			if isCheckStatusActive(wfStatus) {
				hasActive = true
			}
			placeholder := sliceWorkflowNode{
				ID:           fmt.Sprintf("run-placeholder-%d", rd.run.ID),
				RunID:        rd.run.ID,
				WorkflowName: wfName,
				WorkflowPath: rd.run.Path,
				Name:         wfName,
				Status:       wfStatus,
				Conclusion:   wfConclusion,
				Duration:     wfDur,
				HTMLURL:      rd.run.HTMLURL,
				StartedAt:    firstNonEmpty(rd.run.RunStartedAt, rd.run.CreatedAt),
				CompletedAt:  rd.run.UpdatedAt,
			}
			workflows = append(workflows, sliceWorkflowPipeline{
				ID:         fmt.Sprintf("run-%d", rd.run.ID),
				RunID:      rd.run.ID,
				Name:       wfName,
				Path:       rd.run.Path,
				Event:      rd.run.Event,
				RunNumber:  rd.run.RunNumber,
				RunAttempt: rd.run.RunAttempt,
				Status:     wfStatus,
				Conclusion: wfConclusion,
				HTMLURL:    rd.run.HTMLURL,
				CreatedAt:  rd.run.CreatedAt,
				UpdatedAt:  rd.run.UpdatedAt,
				Duration:   wfDur,
				Jobs:       []sliceWorkflowNode{placeholder},
			})
			allNodes = append(allNodes, placeholder)
			continue
		}
		wfNodes := make([]sliceWorkflowNode, 0, len(rd.jobs))
		for _, job := range rd.jobs {
			if job.ID > 0 {
				matchedCheckIDs[job.ID] = struct{}{}
			}
			cr, hasCR := checkByID[job.ID]
			node := buildWorkflowNodeFromActionJob(rd.run, job, cr, hasCR)
			if isCheckStatusActive(node.Status) {
				hasActive = true
			}
			wfNodes = append(wfNodes, node)
		}
		resolveWorkflowJobDependencies(wfNodes, rd.yamlJobs)
		workflows = append(workflows, sliceWorkflowPipeline{
			ID:         fmt.Sprintf("run-%d", rd.run.ID),
			RunID:      rd.run.ID,
			Name:       wfName,
			Path:       rd.run.Path,
			Event:      rd.run.Event,
			RunNumber:  rd.run.RunNumber,
			RunAttempt: rd.run.RunAttempt,
			Status:     wfStatus,
			Conclusion: wfConclusion,
			HTMLURL:    rd.run.HTMLURL,
			CreatedAt:  rd.run.CreatedAt,
			UpdatedAt:  rd.run.UpdatedAt,
			Duration:   wfDur,
			Jobs:       wfNodes,
		})
		allNodes = append(allNodes, wfNodes...)
	}

	// 将未能归入 Actions Workflow Run 的外部检查（如 Cloudflare、Vercel、Codecov）单独收口；
	// 已由同 SHA 更新 Run 取代的历史 github-actions CheckRun 不再误归入「外部检查」。
	externalNodes := make([]sliceWorkflowNode, 0)
	hasActionsPipelines := len(workflows) > 0
	for i, cr := range rawChecks {
		if cr.ID > 0 {
			if _, seen := matchedCheckIDs[cr.ID]; seen {
				continue
			}
		}
		if hasActionsPipelines && cr.App != nil && strings.EqualFold(strings.TrimSpace(cr.App.Slug), "github-actions") {
			continue
		}
		node := buildWorkflowNodeFromCheckRun(cr, i)
		if isCheckStatusActive(node.Status) {
			hasActive = true
		}
		externalNodes = append(externalNodes, node)
		allNodes = append(allNodes, node)
	}
	if len(externalNodes) > 0 {
		extStatus, extConclusion := aggregateNodesStatus(externalNodes)
		workflows = append(workflows, sliceWorkflowPipeline{
			ID:         "external-checks",
			Name:       t(loc, "checks.external_group", nil),
			Status:     extStatus,
			Conclusion: extConclusion,
			IsExternal: true,
			Jobs:       externalNodes,
		})
	}

	// 泳道按「失败 → 运行中 → 通过 → 外部」排序，确保异常工作流第一时间置顶。
	sort.SliceStable(workflows, func(i, j int) bool {
		pi := workflowSortRank(workflows[i])
		pj := workflowSortRank(workflows[j])
		if pi != pj {
			return pi < pj
		}
		return workflows[i].RunID > workflows[j].RunID
	})

	// 兼容既有摘要统计口径（使用完整节点列表构造 ghCheckRun 视图）。
	summaryInputs := make([]ghCheckRun, 0, len(allNodes))
	for _, n := range allNodes {
		summaryInputs = append(summaryInputs, ghCheckRun{
			ID:         n.CheckRunID,
			Name:       n.Name,
			Status:     n.Status,
			Conclusion: n.Conclusion,
			HTMLURL:    n.HTMLURL,
		})
	}
	cs := summarizeCheckRuns(summaryInputs, loc)
	res := map[string]any{
		"repo":            target.Slug(),
		"number":          num,
		"state":           prDisplayState(pr),
		"ref":             ref,
		"summary":         cs.Text,
		"tone":            cs.Tone,
		"hasActiveChecks": hasActive,
		"checks":          allNodes,
		"workflows":       workflows,
	}
	if checksDegraded {
		return uncacheableSlicePayload{payload: res}, nil, nil
	}
	return res, &cachedSliceSnapshot{HeadSHA: ref, PRState: prDisplayState(pr)}, nil
}

func (p *Plugin) queryPRCheckLogSlice(ctx context.Context, host *pluginsdk.HostClient, loc string, target resolvedRepo, num int, rawTargetID string) (any, *cachedSliceSnapshot, error) {
	return p.queryCheckOrJobLogSlice(ctx, host, loc, target, num, rawTargetID, false)
}

func (p *Plugin) negCheckEntityKey(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, targetID int64) string {
	rawTok, hasTok := p.readToken(ctx, host)
	ghHost := p.resolveGitHubHost(ctx, host)
	return strings.ToLower(ghHost) + "|" + tokenCacheFingerprint(rawTok, hasTok) + "|" +
		strings.ToLower(owner) + "/" + strings.ToLower(repo) + "|" + strconv.FormatInt(targetID, 10)
}

func (p *Plugin) isWithinCompletedLogGraceWindow(entityKey, completedAt string) bool {
	if p != nil && entityKey != "" {
		now := time.Now()
		p.mu.Lock()
		if p.completedJobSeenAt == nil {
			p.completedJobSeenAt = make(map[string]time.Time)
		}
		seenAt, exists := p.completedJobSeenAt[entityKey]
		if !exists {
			if len(p.completedJobSeenAt) >= maxNegCheckCacheEntries {
				for k := range p.completedJobSeenAt {
					delete(p.completedJobSeenAt, k)
					break
				}
			}
			p.completedJobSeenAt[entityKey] = now
			seenAt = now
		}
		p.mu.Unlock()
		// 若服务端明确标注已完成很久（> 5min，远超典型时钟偏移），无需盲等；否则以 Daemon 本地单调观测窗为准（45s）。
		if ts, ok := parseRFC3339Safe(completedAt); ok && time.Since(ts) > 5*time.Minute {
			return false
		}
		return now.Sub(seenAt) <= jobLogArchiveGraceWindow
	}
	return isRecentlyCompleted(completedAt, jobLogArchiveGraceWindow)
}

func (p *Plugin) queryCheckOrJobLogSlice(ctx context.Context, host *pluginsdk.HostClient, loc string, target resolvedRepo, num int, rawTargetID string, onlyActionsJob bool) (any, *cachedSliceSnapshot, error) {
	idStr := strings.TrimSpace(rawTargetID)
	targetID, err := strconv.ParseInt(idStr, 10, 64)
	if err != nil || targetID <= 0 {
		return nil, nil, errors.New(t(loc, "checks.err_invalid_check_id", nil))
	}

	entityKey := p.negCheckEntityKey(ctx, host, target.Owner, target.Repo, targetID)
	skipJobDetail := false
	skipCheckRun := onlyActionsJob
	if p != nil {
		p.mu.Lock()
		if !onlyActionsJob {
			_, skipJobDetail = p.nonActionJobIDs[entityKey]
		}
		if !skipCheckRun {
			_, skipCheckRun = p.unavailableCheckRunIDs[entityKey]
		}
		p.mu.Unlock()
	}

	var (
		job         *ghActionJob
		jobErr      error
		checkRun    *ghCheckRun
		checkRunErr error
		annotations []ghCheckAnnotation
		logCode     int
		rawLog      string
		truncated   bool
		totalBytes  int
		logErr      error
		wg          sync.WaitGroup
	)
	// 第一阶段：仅拉取支持 If-None-Match 304 免计主配额的 Job 详情与 CheckRun 摘要，
	// 并通过负缓存拦截外部 CheckRun 5s 重复打 /actions/jobs/{id} 404 以及 run:*:job_log:* 无谓打 /check-runs/{id} 403/404。
	if !skipJobDetail {
		wg.Add(1)
		go func() {
			defer wg.Done()
			job, jobErr = p.fetchActionJobDetail(withConditionalRevalidate(ctx), host, target.Owner, target.Repo, targetID)
		}()
	}
	if !skipCheckRun {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cr, cErr := p.fetchSingleCheckRun(withConditionalRevalidate(withoutHTTPProbeTracker(ctx)), host, target.Owner, target.Repo, targetID)
			if cErr == nil {
				checkRun = cr
			} else {
				checkRunErr = cErr
			}
		}()
	}
	wg.Wait()

	// 写入有界负缓存：外部 CheckRun 的 /actions/jobs 404 与缺权限/不存在的 /check-runs 403/404 不再于后续轮询反复扣主配额。
	if p != nil {
		var jobAPIErr, crAPIErr *githubAPIError
		markNonAction := !onlyActionsJob && job == nil && checkRun != nil &&
			((errors.As(jobErr, &jobAPIErr) && jobAPIErr.StatusCode == http.StatusNotFound) ||
				(checkRun.App != nil && checkRun.App.Slug != "" && !strings.EqualFold(strings.TrimSpace(checkRun.App.Slug), "github-actions")))
		markUnavailCR := !skipCheckRun && checkRun == nil && job != nil &&
			errors.As(checkRunErr, &crAPIErr) &&
			(crAPIErr.StatusCode == http.StatusNotFound || (crAPIErr.StatusCode == http.StatusForbidden && crAPIErr.RateLimit != "0"))
		if markNonAction || markUnavailCR {
			p.mu.Lock()
			if markNonAction {
				if p.nonActionJobIDs == nil {
					p.nonActionJobIDs = make(map[string]struct{})
				}
				if len(p.nonActionJobIDs) >= maxNegCheckCacheEntries {
					for k := range p.nonActionJobIDs {
						delete(p.nonActionJobIDs, k)
						break
					}
				}
				p.nonActionJobIDs[entityKey] = struct{}{}
			}
			if markUnavailCR {
				if p.unavailableCheckRunIDs == nil {
					p.unavailableCheckRunIDs = make(map[string]struct{})
				}
				if len(p.unavailableCheckRunIDs) >= maxNegCheckCacheEntries {
					for k := range p.unavailableCheckRunIDs {
						delete(p.unavailableCheckRunIDs, k)
						break
					}
				}
				p.unavailableCheckRunIDs[entityKey] = struct{}{}
			}
			p.mu.Unlock()
		}
	}

	if job == nil && checkRun == nil {
		if jobErr != nil {
			return nil, nil, jobErr
		}
		if checkRunErr != nil {
			return nil, nil, checkRunErr
		}
		return nil, nil, errors.New(t(loc, "client.err_not_found", nil))
	}

	isActionsJob := job != nil && job.ID > 0
	probeStatus := ""
	probeConclusion := ""
	probeStartedAt := ""
	if job != nil {
		probeStatus = strings.ToLower(strings.TrimSpace(job.Status))
		probeConclusion = strings.ToLower(strings.TrimSpace(job.Conclusion))
		probeStartedAt = strings.TrimSpace(job.StartedAt)
	}
	if probeStatus == "" && checkRun != nil {
		probeStatus = strings.ToLower(strings.TrimSpace(checkRun.Status))
		probeConclusion = strings.ToLower(strings.TrimSpace(checkRun.Conclusion))
		probeStartedAt = strings.TrimSpace(checkRun.StartedAt)
	}
	isActiveJob := isCheckStatusActive(probeStatus)
	isUnrunSkippedJob := probeConclusion == "skipped" || (probeConclusion == "cancelled" && probeStartedAt == "")

	// 第二阶段：仅对已终态且实际运行过的 Actions Job 拉取归档日志（命中本地不可变缓存时零网络），
	// 并仅对已终态或显式带标注计数的 CheckRun 拉取标注，彻底消除 5s 活跃轮询与 skipped 任务的 404 配额泄漏。
	shouldFetchLog := isActionsJob && !isActiveJob && !isUnrunSkippedJob
	shouldFetchAnnotations := checkRun != nil && (!isActiveJob || (checkRun.Output != nil && checkRun.Output.AnnotationsCount > 0))
	if shouldFetchLog || shouldFetchAnnotations {
		var stage2WG sync.WaitGroup
		if shouldFetchAnnotations {
			stage2WG.Add(1)
			go func() {
				defer stage2WG.Done()
				if ann, aErr := p.fetchCheckRunAnnotations(withoutHTTPProbeTracker(ctx), host, target.Owner, target.Repo, targetID); aErr == nil {
					annotations = ann
				}
			}()
		}
		if shouldFetchLog {
			stage2WG.Add(1)
			go func() {
				defer stage2WG.Done()
				logCode, rawLog, truncated, totalBytes, logErr = p.fetchActionJobLog(withoutHTTPProbeTracker(ctx), host, target.Owner, target.Repo, targetID)
			}()
		}
		stage2WG.Wait()
	}

	status := ""
	conclusion := ""
	name := ""
	workflowName := ""
	htmlURL := ""
	startedAt := ""
	completedAt := ""
	runnerName := ""
	var labels []string
	var runID int64
	var steps []sliceCheckStep

	if job != nil {
		runID = job.RunID
		name = strings.TrimSpace(job.Name)
		workflowName = strings.TrimSpace(job.WorkflowName)
		status = strings.ToLower(strings.TrimSpace(job.Status))
		conclusion = strings.ToLower(strings.TrimSpace(job.Conclusion))
		htmlURL = strings.TrimSpace(job.HTMLURL)
		startedAt = strings.TrimSpace(job.StartedAt)
		completedAt = strings.TrimSpace(job.CompletedAt)
		runnerName = strings.TrimSpace(job.RunnerName)
		labels = job.Labels
		steps = convertActionSteps(job.Steps)
	}
	if checkRun != nil {
		name = firstNonEmpty(name, strings.TrimSpace(checkRun.Name))
		status = firstNonEmpty(status, strings.ToLower(strings.TrimSpace(checkRun.Status)))
		conclusion = firstNonEmpty(conclusion, strings.ToLower(strings.TrimSpace(checkRun.Conclusion)))
		htmlURL = firstNonEmpty(htmlURL, strings.TrimSpace(checkRun.HTMLURL), strings.TrimSpace(checkRun.DetailsURL))
		startedAt = firstNonEmpty(startedAt, strings.TrimSpace(checkRun.StartedAt))
		completedAt = firstNonEmpty(completedAt, strings.TrimSpace(checkRun.CompletedAt))
	}

	logStatus := "unavailable"
	switch {
	case logErr == nil && (len(rawLog) > 0 || logCode == http.StatusOK):
		logStatus = "available"
	case !isActionsJob:
		logStatus = "check_output"
	case isCheckStatusActive(status):
		logStatus = "pending_live"
	case logCode == http.StatusNotFound:
		// skipped 或未启动即取消的任务永不生成日志；正常完成任务存在 2–5s 归档落盘延迟，
		// 基于 Daemon 本地单调观测窗等待归档，免受宿主机时钟偏移影响。
		if isUnrunSkippedJob {
			logStatus = "unavailable"
		} else if p.isWithinCompletedLogGraceWindow(entityKey, completedAt) {
			logStatus = "pending_live"
		} else {
			logStatus = "unavailable"
		}
	case logCode == http.StatusGone:
		logStatus = "expired"
	case logCode == http.StatusUnauthorized || logCode == http.StatusForbidden:
		logStatus = "permission_required"
	}

	annItems := make([]sliceCheckAnnotation, 0, len(annotations))
	for _, a := range annotations {
		msg := strings.TrimSpace(a.Message)
		if msg == "" {
			continue
		}
		annItems = append(annItems, sliceCheckAnnotation{
			Path:       strings.TrimSpace(a.Path),
			StartLine:  a.StartLine,
			EndLine:    a.EndLine,
			Level:      firstNonEmpty(strings.ToLower(strings.TrimSpace(a.AnnotationLevel)), "notice"),
			Title:      strings.TrimSpace(a.Title),
			Message:    msg,
			RawDetails: strings.TrimSpace(a.RawDetails),
		})
	}

	durText, durMs := computeDurationFields(startedAt, completedAt, isCheckStatusActive(status))
	res := map[string]any{
		"repo":         target.Slug(),
		"number":       num,
		"id":           strconv.FormatInt(targetID, 10),
		"jobId":        targetID,
		"checkRunId":   targetID,
		"runId":        runID,
		"name":         name,
		"workflowName": workflowName,
		"status":       status,
		"conclusion":   conclusion,
		"startedAt":    startedAt,
		"completedAt":  completedAt,
		"duration":     durText,
		"durationMs":   durMs,
		"runnerName":   runnerName,
		"labels":       labels,
		"htmlUrl":      htmlURL,
		"isActionsJob": isActionsJob,
		"steps":        steps,
		"annotations":  annItems,
		"logStatus":    logStatus,
		"rawLog":       rawLog,
		"truncated":    truncated,
		"totalBytes":   totalBytes,
	}
	if checkRun != nil && checkRun.Output != nil {
		title := strings.TrimSpace(checkRun.Output.Title)
		summary := strings.TrimSpace(checkRun.Output.Summary)
		text := strings.TrimSpace(checkRun.Output.Text)
		if title != "" || summary != "" || text != "" {
			res["output"] = map[string]any{
				"title":   title,
				"summary": summary,
				"text":    text,
			}
		}
	}
	return res, &cachedSliceSnapshot{PRState: status}, nil
}

// ==============================
// 内部转换、排序与日志安全截断辅助
// ==============================

func deduplicateLatestWorkflowRuns(runs []ghWorkflowRun, limit int) []ghWorkflowRun {
	if len(runs) == 0 {
		return nil
	}
	latestByKey := make(map[string]ghWorkflowRun, len(runs))
	order := make([]string, 0, len(runs))
	for _, r := range runs {
		key := strings.TrimSpace(r.Path)
		if key == "" && r.WorkflowID > 0 {
			key = fmt.Sprintf("wf:%d", r.WorkflowID)
		}
		if key == "" {
			key = strings.TrimSpace(r.Name)
		}
		if key == "" {
			key = fmt.Sprintf("run:%d", r.ID)
		}
		if ev := strings.ToLower(strings.TrimSpace(r.Event)); ev != "" {
			key += "|" + ev
		}
		prev, exists := latestByKey[key]
		if !exists {
			order = append(order, key)
			latestByKey[key] = r
			continue
		}
		if r.ID > prev.ID || (r.ID == prev.ID && r.RunAttempt > prev.RunAttempt) {
			latestByKey[key] = r
		}
	}
	out := make([]ghWorkflowRun, 0, min(len(order), limit))
	for _, k := range order {
		out = append(out, latestByKey[k])
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out
}

func buildWorkflowNodeFromActionJob(run ghWorkflowRun, job ghActionJob, cr ghCheckRun, hasCR bool) sliceWorkflowNode {
	status := strings.ToLower(strings.TrimSpace(job.Status))
	conclusion := strings.ToLower(strings.TrimSpace(job.Conclusion))
	steps := convertActionSteps(job.Steps)
	completedSteps := 0
	currentStep := ""
	for _, st := range steps {
		if st.Status == "completed" {
			completedSteps++
		} else if currentStep == "" && (st.Status == "in_progress" || st.Status == "queued") {
			currentStep = st.Name
		}
	}
	durText, durMs := computeDurationFields(job.StartedAt, job.CompletedAt, isCheckStatusActive(status))
	summary := ""
	if hasCR && cr.Output != nil {
		summary = firstNonEmpty(strings.TrimSpace(cr.Output.Title), strings.TrimSpace(cr.Output.Summary))
	}
	if summary == "" && currentStep != "" && isCheckStatusActive(status) {
		summary = currentStep
	}
	htmlURL := firstNonEmpty(strings.TrimSpace(job.HTMLURL), strings.TrimSpace(cr.HTMLURL), strings.TrimSpace(cr.DetailsURL), strings.TrimSpace(run.HTMLURL))
	appName := "GitHub Actions"
	appSlug := "github-actions"
	if hasCR && cr.App != nil {
		appName = firstNonEmpty(strings.TrimSpace(cr.App.Name), appName)
		appSlug = firstNonEmpty(strings.TrimSpace(cr.App.Slug), appSlug)
	}
	return sliceWorkflowNode{
		ID:              strconv.FormatInt(job.ID, 10),
		JobID:           job.ID,
		CheckRunID:      job.ID,
		RunID:           job.RunID,
		WorkflowName:    firstNonEmpty(strings.TrimSpace(job.WorkflowName), strings.TrimSpace(run.Name)),
		WorkflowPath:    strings.TrimSpace(run.Path),
		Name:            strings.TrimSpace(job.Name),
		Status:          status,
		Conclusion:      conclusion,
		HTMLURL:         htmlURL,
		DetailsURL:      htmlURL,
		URL:             htmlURL,
		StartedAt:       strings.TrimSpace(job.StartedAt),
		CompletedAt:     strings.TrimSpace(job.CompletedAt),
		Duration:        durText,
		DurationMs:      durMs,
		Summary:         summary,
		RunnerName:      strings.TrimSpace(job.RunnerName),
		Labels:          job.Labels,
		AppName:         appName,
		AppSlug:         appSlug,
		IsActionsJob:    true,
		Steps:           steps,
		StepsCompleted:  completedSteps,
		StepsTotal:      len(steps),
		CurrentStepName: currentStep,
	}
}

func buildWorkflowNodeFromCheckRun(cr ghCheckRun, idx int) sliceWorkflowNode {
	status := strings.ToLower(strings.TrimSpace(cr.Status))
	conclusion := strings.ToLower(strings.TrimSpace(cr.Conclusion))
	id := fmt.Sprintf("chk-%d", idx)
	if cr.ID > 0 {
		id = strconv.FormatInt(cr.ID, 10)
	}
	durText, durMs := computeDurationFields(cr.StartedAt, cr.CompletedAt, isCheckStatusActive(status))
	summary := ""
	if cr.Output != nil {
		summary = firstNonEmpty(strings.TrimSpace(cr.Output.Title), strings.TrimSpace(cr.Output.Summary))
	}
	htmlURL := firstNonEmpty(strings.TrimSpace(cr.HTMLURL), strings.TrimSpace(cr.DetailsURL))
	appName := ""
	appSlug := ""
	if cr.App != nil {
		appName = strings.TrimSpace(cr.App.Name)
		appSlug = strings.TrimSpace(cr.App.Slug)
	}
	return sliceWorkflowNode{
		ID:           id,
		CheckRunID:   cr.ID,
		Name:         strings.TrimSpace(cr.Name),
		Status:       status,
		Conclusion:   conclusion,
		HTMLURL:      htmlURL,
		DetailsURL:   htmlURL,
		URL:          htmlURL,
		StartedAt:    strings.TrimSpace(cr.StartedAt),
		CompletedAt:  strings.TrimSpace(cr.CompletedAt),
		Duration:     durText,
		DurationMs:   durMs,
		Summary:      summary,
		AppName:      appName,
		AppSlug:      appSlug,
		IsActionsJob: strings.EqualFold(appSlug, "github-actions"),
	}
}

func convertActionSteps(raw []ghActionStep) []sliceCheckStep {
	if len(raw) == 0 {
		return nil
	}
	out := make([]sliceCheckStep, 0, len(raw))
	for _, st := range raw {
		status := strings.ToLower(strings.TrimSpace(st.Status))
		durText, durMs := computeDurationFields(st.StartedAt, st.CompletedAt, isCheckStatusActive(status))
		out = append(out, sliceCheckStep{
			Number:      st.Number,
			Name:        strings.TrimSpace(st.Name),
			Status:      status,
			Conclusion:  strings.ToLower(strings.TrimSpace(st.Conclusion)),
			StartedAt:   strings.TrimSpace(st.StartedAt),
			CompletedAt: strings.TrimSpace(st.CompletedAt),
			Duration:    durText,
			DurationMs:  durMs,
		})
	}
	sort.SliceStable(out, func(i, j int) bool {
		return out[i].Number < out[j].Number
	})
	return out
}

func isCheckStatusActive(status string) bool {
	s := strings.ToLower(strings.TrimSpace(status))
	return s != "" && s != "completed"
}

func isCheckConclusionFailure(conclusion string) bool {
	c := strings.ToLower(strings.TrimSpace(conclusion))
	return c == "failure" || c == "timed_out" || c == "action_required" || c == "startup_failure"
}

func aggregateNodesStatus(nodes []sliceWorkflowNode) (string, string) {
	hasPending := false
	hasFailure := false
	for _, n := range nodes {
		if isCheckStatusActive(n.Status) {
			hasPending = true
		} else if isCheckConclusionFailure(n.Conclusion) {
			hasFailure = true
		}
	}
	if hasFailure {
		return "completed", "failure"
	}
	if hasPending {
		return "in_progress", ""
	}
	return "completed", "success"
}

func workflowSortRank(wf sliceWorkflowPipeline) int {
	if wf.IsExternal {
		return 3
	}
	for _, j := range wf.Jobs {
		if isCheckConclusionFailure(j.Conclusion) {
			return 0
		}
	}
	if isCheckConclusionFailure(wf.Conclusion) {
		return 0
	}
	if isCheckStatusActive(wf.Status) {
		return 1
	}
	for _, j := range wf.Jobs {
		if isCheckStatusActive(j.Status) {
			return 1
		}
	}
	return 2
}

func workflowBasename(p string) string {
	trimmed := strings.TrimSpace(p)
	if trimmed == "" {
		return ""
	}
	if idx := strings.LastIndexByte(trimmed, '/'); idx >= 0 && idx+1 < len(trimmed) {
		return trimmed[idx+1:]
	}
	return trimmed
}

func computeDurationFields(startedAt, completedAt string, active bool) (string, int64) {
	start, ok := parseRFC3339Safe(startedAt)
	if !ok {
		return "", 0
	}
	var end time.Time
	if !active {
		if c, ok2 := parseRFC3339Safe(completedAt); ok2 {
			end = c
		}
	}
	if end.IsZero() {
		if !active {
			return "", 0
		}
		end = time.Now()
	}
	d := end.Sub(start)
	if d < 0 {
		d = 0
	}
	return formatShortDuration(d), d.Milliseconds()
}

func formatDurationRange(startedAt, completedAt string, active bool) string {
	text, _ := computeDurationFields(startedAt, completedAt, active)
	return text
}

func parseRFC3339Safe(raw string) (time.Time, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return time.Time{}, false
	}
	if ts, err := time.Parse(time.RFC3339Nano, trimmed); err == nil {
		return ts, true
	}
	if ts, err := time.Parse(time.RFC3339, trimmed); err == nil {
		return ts, true
	}
	return time.Time{}, false
}

func formatShortDuration(d time.Duration) string {
	sec := int64(d.Seconds())
	if sec < 60 {
		return fmt.Sprintf("%ds", sec)
	}
	mins := sec / 60
	remSec := sec % 60
	if mins < 60 {
		return fmt.Sprintf("%dm %ds", mins, remSec)
	}
	hours := mins / 60
	remMin := mins % 60
	return fmt.Sprintf("%dh %dm", hours, remMin)
}

func isRecentlyCompleted(completedAt string, window time.Duration) bool {
	ts, ok := parseRFC3339Safe(completedAt)
	if !ok {
		return false
	}
	return time.Since(ts) <= window
}

// clipActionLogTailPreservingHead 在超长日志（> maxBytes）时保留开头初始化段落与末尾关键故障日志，
// 按换行边界整齐切分，避免截断 UTF-8 字符或丢弃末尾报错栈。
func clipActionLogTailPreservingHead(raw string, maxBytes, headKeep int) (string, bool) {
	if maxBytes <= 0 || len(raw) <= maxBytes {
		return raw, false
	}
	if headKeep < 0 || headKeep >= maxBytes/2 {
		headKeep = maxBytes / 8
	}
	tailKeep := maxBytes - headKeep - 128
	if tailKeep < 1024 {
		tailKeep = maxBytes
		headKeep = 0
	}

	headPart := ""
	if headKeep > 0 && headKeep < len(raw) {
		headCut := strings.LastIndexByte(raw[:headKeep], '\n')
		if headCut > 0 {
			headPart = raw[:headCut]
		}
	}
	tailStart := len(raw) - tailKeep
	if tailStart < 0 {
		tailStart = 0
	}
	if nl := strings.IndexByte(raw[tailStart:], '\n'); nl >= 0 && tailStart+nl+1 < len(raw) {
		tailStart += nl + 1
	}
	omittedBytes := max(0, tailStart-len(headPart))
	marker := fmt.Sprintf("\n... [%d KiB omitted] ...\n", max(1, omittedBytes/1024))
	if headPart == "" {
		return marker + raw[tailStart:], true
	}
	return headPart + marker + raw[tailStart:], true
}

// ==============================
// 根列表 Action 标签（repo:actions）与独立运行详情两栏视图（run-<slug>#<runId>）
// ==============================

func workflowRunDisplayState(run *ghWorkflowRun) string {
	if run == nil {
		return "unknown"
	}
	st := strings.ToLower(strings.TrimSpace(run.Status))
	conc := strings.ToLower(strings.TrimSpace(run.Conclusion))
	if st != "" && st != "completed" {
		return st
	}
	if conc != "" {
		return conc
	}
	return firstNonEmpty(st, "completed")
}

func workflowRunSemanticIconAndBadge(loc string, run *ghWorkflowRun) (string, string, string) {
	st := workflowRunDisplayState(run)
	switch st {
	case "success":
		return "action-pass", t(loc, "actions.state_success", nil), "primary"
	case "failure", "timed_out", "action_required", "startup_failure":
		return "action-fail", t(loc, "actions.state_failure", nil), "destructive"
	case "cancelled", "skipped", "neutral", "stale":
		return "action-skipped", t(loc, "actions.state_cancelled", nil), "muted"
	case "queued", "waiting", "pending", "requested":
		return "action-pending", t(loc, "actions.state_queued", nil), "amber"
	default:
		return "action-pending", t(loc, "actions.state_running", nil), "amber"
	}
}

func workflowRunActor(run ghWorkflowRun) ghUser {
	if strings.TrimSpace(run.TriggeringActor.Login) != "" {
		return run.TriggeringActor
	}
	return run.Actor
}

func (p *Plugin) queryRepoActionsWithSearch(
	ctx context.Context,
	host *pluginsdk.HostClient,
	loc string,
	target resolvedRepo,
	sessionID string,
	rawQuery string,
) (any, error) {
	parsed := parseGitHubSearchQueryForSession(rawQuery, sessionID, false)
	accountLogin := p.resolveAuthenticatedLogin(ctx, host)
	if parsed.UsesMe && accountLogin == "" {
		accountLogin = p.resolveAuthenticatedLoginForMe(ctx, host)
	}
	if parsed.UsesMe && accountLogin == "" {
		return nil, errors.New(t(loc, "search.err_me_requires_login", nil))
	}

	if parsed.BoardOnly {
		return p.queryBoardTrackedActions(ctx, host, loc, target, sessionID, parsed, accountLogin)
	}

	repos := resolveQueryTargetRepos(target, parsed)
	if len(repos) == 0 {
		return map[string]any{
			"repo":       target.Slug(),
			"queryMode":  "rest",
			"totalCount": 0,
			"items":      []map[string]any{},
		}, nil
	}
	multiRepo := len(repos) > 1

	opts := workflowRunListOpts{PerPage: 30}
	if multiRepo {
		opts.PerPage = max(10, 35/len(repos))
	}
	for _, q := range parsed.Qualifiers {
		if q.Negated {
			continue
		}
		val := strings.TrimSpace(q.Value)
		if val == "" {
			continue
		}
		if strings.EqualFold(val, "@me") && accountLogin != "" {
			val = accountLogin
		}
		lv := strings.ToLower(val)
		switch q.Key {
		case "actor", "author":
			opts.Actor = strings.TrimPrefix(val, "@")
		case "branch", "head":
			opts.Branch = val
		case "event":
			opts.Event = lv
		case "is", "status", "state":
			switch lv {
			case "queued", "in_progress", "completed", "waiting", "success", "failure", "cancelled", "skipped", "timed_out", "neutral":
				opts.Status = lv
			}
		}
	}
	if opts.Actor == "" && len(parsed.Mentions) == 1 {
		m := parsed.Mentions[0]
		if strings.EqualFold(m, "me") && accountLogin != "" {
			opts.Actor = accountLogin
		} else if !strings.EqualFold(m, "me") {
			opts.Actor = strings.TrimPrefix(m, "@")
		}
	}

	type repoRunsBatch struct {
		repo       resolvedRepo
		runs       []ghWorkflowRun
		totalCount int
		err        error
	}
	batches := make([]repoRunsBatch, len(repos))
	sem := make(chan struct{}, boardFetchConcurrency)
	var wg sync.WaitGroup
	for i, r := range repos {
		wg.Add(1)
		go func(idx int, rt resolvedRepo) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			fetchCtx := ctx
			if multiRepo {
				fetchCtx = withoutHTTPProbeTracker(ctx)
			}
			runs, totalCount, err := p.fetchRepoWorkflowRuns(fetchCtx, host, rt.Owner, rt.Repo, opts)
			batches[idx] = repoRunsBatch{repo: rt, runs: runs, totalCount: totalCount, err: err}
		}(i, r)
	}
	wg.Wait()

	type mixedRun struct {
		repo resolvedRepo
		run  ghWorkflowRun
	}
	var merged []mixedRun
	totalSum := 0
	var firstErr error
	for _, b := range batches {
		if b.err != nil {
			if firstErr == nil {
				firstErr = b.err
			}
			continue
		}
		totalSum += b.totalCount
		for _, r := range b.runs {
			if matchesWorkflowRunLocalQuery(r, parsed, accountLogin) {
				merged = append(merged, mixedRun{repo: b.repo, run: r})
			}
		}
	}
	if len(merged) == 0 && firstErr != nil {
		return nil, firstErr
	}
	sort.SliceStable(merged, func(i, j int) bool {
		if merged[i].run.UpdatedAt != merged[j].run.UpdatedAt {
			return merged[i].run.UpdatedAt > merged[j].run.UpdatedAt
		}
		return merged[i].run.ID > merged[j].run.ID
	})

	items := make([]map[string]any, 0, len(merged))
	avatars := make([]string, 0, len(merged))
	for _, m := range merged {
		rows, avs := buildActionCompactItems(loc, m.repo, []ghWorkflowRun{m.run}, false)
		for _, row := range rows {
			if multiRepo {
				prependRepoToSubtitle(row, m.repo.Slug())
			}
			items = append(items, row)
		}
		avatars = append(avatars, avs...)
	}
	hasPureLocalFilter := parsed.DirectNum > 0 || len(parsed.FreeTerms) > 0
	if !hasPureLocalFilter {
		for _, q := range parsed.Qualifiers {
			if q.Negated || q.Key == "workflow" {
				hasPureLocalFilter = true
				break
			}
		}
	}
	reportedTotal := len(items)
	if !hasPureLocalFilter {
		reportedTotal = max(totalSum, len(items))
	}
	res := map[string]any{
		"repo":       target.Slug(),
		"queryMode":  "rest",
		"totalCount": reportedTotal,
		"items":      items,
	}
	if avatarMap := p.buildCachedAvatarMap(avatars...); len(avatarMap) > 0 {
		res["avatarMap"] = avatarMap
	}
	return res, nil
}

func (p *Plugin) queryBoardTrackedActions(
	ctx context.Context,
	host *pluginsdk.HostClient,
	loc string,
	target resolvedRepo,
	sessionID string,
	parsed parsedGitHubSearchQuery,
	accountLogin string,
) (any, error) {
	state := p.loadBoardSessionState(ctx, host, sessionID)
	sortBoardTracks(state.Tracks)

	var (
		runTracks    []storedBoardTrack
		commitTracks []storedBoardTrack
	)
	for _, tr := range state.Tracks {
		switch tr.Kind {
		case "run":
			if tr.RunID > 0 && tr.Owner != "" && tr.Repo != "" {
				runTracks = append(runTracks, tr)
			}
		case "commit":
			if tr.SHA != "" && tr.Owner != "" && tr.Repo != "" {
				commitTracks = append(commitTracks, tr)
			}
		}
	}
	prTracks := p.resolveBoardTrackedPRs(ctx, host, sessionID)

	if len(runTracks) == 0 && len(prTracks) == 0 && len(commitTracks) == 0 {
		return map[string]any{
			"repo":       target.Slug(),
			"queryMode":  "board",
			"boardEmpty": true,
			"totalCount": 0,
			"emptyText":  t(loc, "search.empty_board_actions", nil),
			"items":      []map[string]any{},
		}, nil
	}

	type trackedRunEntry struct {
		owner string
		repo  string
		run   ghWorkflowRun
	}
	var (
		mu      sync.Mutex
		seenIDs = make(map[int64]bool)
		entries []trackedRunEntry
	)
	addRun := func(owner, repo string, r ghWorkflowRun) {
		if r.ID <= 0 {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		if seenIDs[r.ID] {
			return
		}
		seenIDs[r.ID] = true
		entries = append(entries, trackedRunEntry{owner: owner, repo: repo, run: r})
	}

	sem := make(chan struct{}, boardFetchConcurrency)
	var wg sync.WaitGroup

	// 1. 直接登记在看板的 Workflow Runs。
	for _, tr := range runTracks {
		wg.Add(1)
		go func(item storedBoardTrack) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			if run, err := p.fetchSingleWorkflowRun(withoutHTTPProbeTracker(ctx), host, item.Owner, item.Repo, item.RunID); err == nil && run != nil {
				addRun(item.Owner, item.Repo, *run)
			} else {
				addRun(item.Owner, item.Repo, ghWorkflowRun{
					ID:           item.RunID,
					RunNumber:    item.Number,
					DisplayTitle: firstNonEmpty(item.Title, fmt.Sprintf("Action #%d", item.RunID)),
					Status:       item.State,
					HTMLURL:      item.CanonicalURL,
					HeadSHA:      item.SHA,
				})
			}
		}(tr)
	}

	// 2. 从看板登记的 PR / Commit 关联的 head SHA 自动聚合对应 Actions 运行记录。
	type shaTarget struct {
		owner string
		repo  string
		sha   string
	}
	shaSeen := make(map[string]bool)
	var shaTargets []shaTarget
	for _, entry := range prTracks {
		if entry.pr != nil && strings.TrimSpace(entry.pr.Head.SHA) != "" {
			k := strings.ToLower(entry.track.Owner+"/"+entry.track.Repo) + "@" + entry.pr.Head.SHA
			if !shaSeen[k] {
				shaSeen[k] = true
				shaTargets = append(shaTargets, shaTarget{owner: entry.track.Owner, repo: entry.track.Repo, sha: entry.pr.Head.SHA})
			}
		}
	}
	for _, tr := range commitTracks {
		k := strings.ToLower(tr.Owner+"/"+tr.Repo) + "@" + tr.SHA
		if !shaSeen[k] {
			shaSeen[k] = true
			shaTargets = append(shaTargets, shaTarget{owner: tr.Owner, repo: tr.Repo, sha: tr.SHA})
		}
	}
	if len(shaTargets) > maxWorkflowRunsPerPR {
		shaTargets = shaTargets[:maxWorkflowRunsPerPR]
	}
	for _, st := range shaTargets {
		wg.Add(1)
		go func(tSha shaTarget) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			if runs, err := p.fetchWorkflowRunsForSHA(withoutHTTPProbeTracker(ctx), host, tSha.owner, tSha.repo, tSha.sha); err == nil {
				for _, r := range runs {
					addRun(tSha.owner, tSha.repo, r)
				}
			}
		}(st)
	}
	wg.Wait()

	sort.SliceStable(entries, func(i, j int) bool {
		if entries[i].run.UpdatedAt != entries[j].run.UpdatedAt {
			return entries[i].run.UpdatedAt > entries[j].run.UpdatedAt
		}
		return entries[i].run.ID > entries[j].run.ID
	})

	preferActiveOnly := !hasExplicitBoardStateQualifier(parsed)
	allItems := make([]map[string]any, 0, len(entries))
	activeItems := make([]map[string]any, 0, len(entries))
	allAvatars := make([]string, 0, len(entries))
	activeAvatars := make([]string, 0, len(entries))
	entrySlugs := make([]string, 0, len(entries))
	for _, e := range entries {
		entrySlugs = append(entrySlugs, e.owner+"/"+e.repo)
	}
	mixedBoardRepos := hasDistinctRepos(entrySlugs)
	for _, e := range entries {
		if !repoMatchesParsedRepoQualifiers(e.owner, e.repo, parsed) {
			continue
		}
		if !matchesWorkflowRunLocalQuery(e.run, parsed, accountLogin) {
			continue
		}
		isActive := isBoardActionActive(e.run)
		itemTarget := target
		itemTarget.Owner = e.owner
		itemTarget.Repo = e.repo
		rows, avs := buildActionCompactItems(loc, itemTarget, []ghWorkflowRun{e.run}, true)
		for _, row := range rows {
			if mixedBoardRepos {
				prependRepoToSubtitle(row, itemTarget.Slug())
			}
			allItems = append(allItems, row)
			if isActive {
				activeItems = append(activeItems, row)
			}
		}
		allAvatars = append(allAvatars, avs...)
		if isActive {
			activeAvatars = append(activeAvatars, avs...)
		}
	}

	items := allItems
	avatars := allAvatars
	if preferActiveOnly && len(activeItems) > 0 {
		items = activeItems
		avatars = activeAvatars
	}

	res := map[string]any{
		"repo":       target.Slug(),
		"queryMode":  "board",
		"boardEmpty": len(entries) == 0,
		"totalCount": len(items),
		"items":      items,
	}
	if len(entries) == 0 {
		res["emptyText"] = t(loc, "search.empty_board_actions", nil)
	}
	if avatarMap := p.buildCachedAvatarMap(avatars...); len(avatarMap) > 0 {
		res["avatarMap"] = avatarMap
	}
	return res, nil
}

func matchesWorkflowRunLocalQuery(run ghWorkflowRun, parsed parsedGitHubSearchQuery, accountLogin string) bool {
	if parsed.DirectNum > 0 {
		return run.RunNumber == parsed.DirectNum || run.ID == int64(parsed.DirectNum)
	}
	resolveHandle := func(v string) string {
		if strings.EqualFold(v, "@me") || strings.EqualFold(v, "me") {
			return accountLogin
		}
		return strings.TrimPrefix(v, "@")
	}
	actor := workflowRunActor(run)
	dispState := workflowRunDisplayState(&run)
	rawStatus := strings.ToLower(strings.TrimSpace(run.Status))
	rawConc := strings.ToLower(strings.TrimSpace(run.Conclusion))

	for _, q := range parsed.Qualifiers {
		val := strings.TrimSpace(q.Value)
		lv := strings.ToLower(val)
		matched := true
		switch q.Key {
		case "is", "status", "state":
			switch lv {
			case "all":
				matched = true
			case "in_progress", "running":
				matched = rawStatus == "in_progress"
			case "queued", "waiting", "pending":
				matched = rawStatus == "queued" || rawStatus == "waiting" || rawStatus == "pending" || rawStatus == "requested"
			case "active":
				matched = isCheckStatusActive(rawStatus)
			case "completed":
				matched = rawStatus == "completed"
			case "failure", "failed":
				matched = isCheckConclusionFailure(rawConc)
			case "success", "passed":
				matched = rawConc == "success"
			case "cancelled", "skipped":
				matched = rawConc == "cancelled" || rawConc == "skipped" || rawConc == "neutral"
			default:
				matched = dispState == lv || rawStatus == lv || rawConc == lv
			}
		case "actor", "author":
			target := resolveHandle(val)
			matched = target == "" || strings.EqualFold(actor.Login, target)
		case "branch", "head":
			matched = strings.Contains(strings.ToLower(run.HeadBranch), lv)
		case "event":
			matched = strings.EqualFold(run.Event, val)
		case "workflow":
			matched = strings.Contains(strings.ToLower(run.Name), lv) || strings.Contains(strings.ToLower(run.Path), lv)
		}
		if q.Negated {
			matched = !matched
		}
		if !matched {
			return false
		}
	}

	for _, m := range parsed.Mentions {
		target := resolveHandle(m)
		if target != "" && !strings.EqualFold(actor.Login, target) {
			return false
		}
	}

	haystack := strings.ToLower(fmt.Sprintf("#%d %d %s %s %s %s %s %s",
		run.RunNumber, run.ID, run.DisplayTitle, run.Name, run.Path, run.HeadBranch, run.Event, actor.Login))
	for _, term := range parsed.FreeTerms {
		if !strings.Contains(haystack, strings.ToLower(term)) {
			return false
		}
	}
	return true
}

func buildActionCompactItems(loc string, target resolvedRepo, runs []ghWorkflowRun, boardTracked bool) ([]map[string]any, []string) {
	slug := target.Slug()
	items := make([]map[string]any, 0, len(runs))
	avatars := make([]string, 0, len(runs))
	for _, r := range runs {
		openViewID := formatRunViewID(slug, r.ID)
		canonical := firstNonEmpty(strings.TrimSpace(r.HTMLURL), fmt.Sprintf("https://%s/%s/actions/runs/%d", target.WebHost(), slug, r.ID))
		icon, _, badgeTone := workflowRunSemanticIconAndBadge(loc, &r)
		actor := workflowRunActor(r)
		if actor.AvatarURL != "" {
			avatars = append(avatars, actor.AvatarURL)
		}
		wfName := firstNonEmpty(strings.TrimSpace(r.Name), workflowBasename(r.Path))
		title := firstNonEmpty(strings.TrimSpace(r.DisplayTitle), wfName, fmt.Sprintf("Action #%d", r.RunNumber))
		subParts := make([]string, 0, 5)
		if wfName != "" && !strings.EqualFold(wfName, title) {
			subParts = append(subParts, wfName)
		}
		if r.HeadBranch != "" {
			subParts = append(subParts, r.HeadBranch)
		}
		if actor.Login != "" {
			subParts = append(subParts, "@"+actor.Login)
		}
		if r.Event != "" {
			subParts = append(subParts, r.Event)
		}
		updatedAtISO := ""
		if dur := formatDurationRange(firstNonEmpty(r.RunStartedAt, r.CreatedAt), r.UpdatedAt, isCheckStatusActive(r.Status)); dur != "" {
			subParts = append(subParts, dur)
		} else {
			updatedAtISO = canonicalISO8601(r.UpdatedAt)
		}
		row := map[string]any{
			"id":           openViewID,
			"kind":         "run",
			"repo":         slug,
			"runId":        r.ID,
			"icon":         icon,
			"tone":         badgeTone,
			"state":        workflowRunDisplayState(&r),
			"title":        title,
			"number":       r.RunNumber,
			"author":       actor.Login,
			"authorAvatar": actor.AvatarURL,
			"branch":       r.HeadBranch,
			"updatedAt":    updatedAtISO,
			"subtitle":     strings.Join(subParts, " · "),
			"optimisticSheet": map[string]any{
				"viewId":       openViewID,
				"title":        fmt.Sprintf("#%d %s", r.RunNumber, title),
				"subtitle":     strings.Join(nonEmptyStrings(wfName, r.HeadBranch), " · "),
				"skeletonKind": "document",
			},
			"pluginEntity": map[string]any{
				"pluginId":     PluginID,
				"canonicalUrl": canonical,
				"targetKey":    fmt.Sprintf("run:%s#%d", slug, r.ID),
				"ruleId":       "verdor-github-run",
				"openViewId":   openViewID,
			},
		}
		if boardTracked {
			row["boardTracked"] = true
		}
		items = append(items, row)
	}
	return items, avatars
}

func nonEmptyStrings(vals ...string) []string {
	out := make([]string, 0, len(vals))
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func buildActionCompactListNode(loc string) *pluginv1.ViewNode {
	const visibleExpr = "state.root_tab == 'actions'"
	props := map[string]any{
		"row_key":              "id",
		"filterStateKey":       "search_query",
		"remoteSearchParamKey": "q",
		"sessionScoped":        true,
		"localFilterFields":    []string{"title", "subtitle", "number", "author", "branch"},
		"emptyText":            t(loc, "actions.empty_compact", nil),
		"emptyQuickFilters":    buildEmptyQuickFilters(loc, "actions"),
		"avatarResolveDataKey": "avatars:resolve",
	}
	return &pluginv1.ViewNode{
		Id:                  "gh-action-list",
		Kind:                "compact_list",
		DataKey:             "repo:actions",
		ClientOnly:          true,
		VisibleWhen:         visibleExpr,
		OptimisticSheetJson: `{"viewIdTemplate":"run-{{repo}}#{{runId}}","titleTemplate":"#{{number}} {{title}}","subtitleTemplate":"{{branch}}","skeletonKind":"document"}`,
		PropsJson:           mustJSON(props),
	}
}

func (p *Plugin) queryRunSlice(ctx context.Context, host *pluginsdk.HostClient, loc, rest, repoHint string) (any, *cachedSliceSnapshot, error) {
	var targetPart, subKind, jobIDStr string
	if idx := strings.Index(rest, ":job_log:"); idx > 0 {
		targetPart = rest[:idx]
		subKind = "job_log"
		jobIDStr = strings.TrimSpace(rest[idx+len(":job_log:"):])
	} else if idx := strings.LastIndexByte(rest, ':'); idx > 0 {
		targetPart = rest[:idx]
		subKind = rest[idx+1:]
	}
	if repoHint != "" && !strings.Contains(targetPart, "#") {
		targetPart = repoHint + "#" + targetPart
	}
	target, runID, err := p.parseRepoAndInt64Spec(ctx, host, loc, targetPart)
	if err != nil {
		return nil, nil, err
	}

	switch subKind {
	case "jobs":
		return p.querySingleWorkflowRunJobsSlice(ctx, host, loc, target, runID)
	case "job_log":
		return p.queryCheckOrJobLogSlice(ctx, host, loc, target, 0, jobIDStr, true)
	default:
		return nil, nil, errors.New(t(loc, "changes.err_invalid_data_key", map[string]string{"key": "run:" + rest}))
	}
}

func (p *Plugin) querySingleWorkflowRunJobsSlice(ctx context.Context, host *pluginsdk.HostClient, loc string, target resolvedRepo, runID int64) (any, *cachedSliceSnapshot, error) {
	var (
		run    *ghWorkflowRun
		runErr error
		jobs   []ghActionJob
		jobErr error
		wg     sync.WaitGroup
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		run, runErr = p.fetchSingleWorkflowRun(ctx, host, target.Owner, target.Repo, runID)
	}()
	go func() {
		defer wg.Done()
		jobs, jobErr = p.fetchWorkflowRunJobs(ctx, host, target.Owner, target.Repo, runID)
	}()
	wg.Wait()

	if runErr != nil && jobErr != nil {
		return nil, nil, runErr
	}
	if run == nil {
		run = &ghWorkflowRun{ID: runID}
	}

	var yamlJobs []parsedYAMLWorkflowJob
	if strings.TrimSpace(run.Path) != "" {
		ref := firstNonEmpty(strings.TrimSpace(run.HeadSHA), strings.TrimSpace(run.HeadBranch))
		yamlJobs = p.fetchWorkflowYAMLJobs(ctx, host, target.Owner, target.Repo, run.Path, ref)
	}

	hasActive := isCheckStatusActive(run.Status)
	nodes := make([]sliceWorkflowNode, 0, len(jobs))
	summaryInputs := make([]ghCheckRun, 0, len(jobs))
	for _, job := range jobs {
		node := buildWorkflowNodeFromActionJob(*run, job, ghCheckRun{}, false)
		if isCheckStatusActive(node.Status) {
			hasActive = true
		}
		nodes = append(nodes, node)
		summaryInputs = append(summaryInputs, ghCheckRun{
			ID:         node.CheckRunID,
			Name:       node.Name,
			Status:     node.Status,
			Conclusion: node.Conclusion,
			HTMLURL:    node.HTMLURL,
		})
	}
	resolveWorkflowJobDependencies(nodes, yamlJobs)

	wfDur := formatDurationRange(firstNonEmpty(run.RunStartedAt, run.CreatedAt), run.UpdatedAt, isCheckStatusActive(run.Status))
	pipeline := sliceWorkflowPipeline{
		ID:         fmt.Sprintf("run-%d", run.ID),
		RunID:      run.ID,
		Name:       firstNonEmpty(strings.TrimSpace(run.Name), workflowBasename(run.Path), fmt.Sprintf("Workflow #%d", run.RunNumber)),
		Path:       run.Path,
		Event:      run.Event,
		RunNumber:  run.RunNumber,
		RunAttempt: run.RunAttempt,
		Status:     strings.ToLower(strings.TrimSpace(run.Status)),
		Conclusion: strings.ToLower(strings.TrimSpace(run.Conclusion)),
		HTMLURL:    run.HTMLURL,
		CreatedAt:  run.CreatedAt,
		UpdatedAt:  run.UpdatedAt,
		Duration:   wfDur,
		Jobs:       nodes,
	}
	cs := summarizeCheckRuns(summaryInputs, loc)
	res := map[string]any{
		"repo":            target.Slug(),
		"runId":           run.ID,
		"runNumber":       run.RunNumber,
		"state":           workflowRunDisplayState(run),
		"status":          strings.ToLower(strings.TrimSpace(run.Status)),
		"conclusion":      strings.ToLower(strings.TrimSpace(run.Conclusion)),
		"ref":             firstNonEmpty(strings.TrimSpace(run.HeadBranch), strings.TrimSpace(run.HeadSHA)),
		"summary":         cs.Text,
		"tone":            cs.Tone,
		"hasActiveChecks": hasActive,
		"checks":          nodes,
		"workflows":       []sliceWorkflowPipeline{pipeline},
	}
	return res, &cachedSliceSnapshot{HeadSHA: run.HeadSHA, PRState: strings.ToLower(strings.TrimSpace(run.Status))}, nil
}

func (p *Plugin) buildRunRailDocument(loc, viewID string, target resolvedRepo, runID int64, isCrossRepo bool) *pluginv1.ViewDocument {
	slug := target.Slug()
	jobsDataKey := formatRunSliceDataKey(slug, runID, "jobs")
	checkListProps := map[string]any{
		"repo":  slug,
		"runId": runID,
		"polling": map[string]any{
			"enabled":       true,
			"intervalMs":    activeChecksPollIntervalMs,
			"minIntervalMs": activeJobLogPollMs,
		},
	}
	if isCrossRepo {
		checkListProps["dataParams"] = map[string]string{"repo": slug}
	}

	doc := &pluginv1.ViewDocument{
		ViewId:       viewID,
		ChromeMode:   edgeChromeMode,
		StaleAfterMs: defaultViewStaleMs,
		DataRev:      p.computeDetailDataRev(loc, viewID, slug, fmt.Sprintf("run:%d", runID)),
		StateJson: mustJSON(map[string]any{
			"repo":  slug,
			"runId": runID,
		}),
		Root: &pluginv1.ViewNode{
			Id:      "gh-run-rail-root",
			Kind:    "stack",
			Surface: "base",
			Children: []*pluginv1.ViewNode{
				{
					Id:   "gh-run-rail-toolbar",
					Kind: "toolbar",
					Children: []*pluginv1.ViewNode{
						{
							Id:         "gh-run-back-btn",
							Kind:       "button",
							Label:      t(loc, "view.back_to_list", nil),
							ActionId:   "close_sheet",
							ActionKind: "close_sheet",
							Tone:       "default",
						},
						{
							Id:   "gh-run-rail-badge",
							Kind: "badge",
							Text: "Action",
							Tone: "primary",
						},
						{
							Id:        "gh-refresh-btn",
							Kind:      "button",
							Label:     t(loc, "view.refresh_btn", nil),
							ActionId:  "refresh",
							Tone:      "default",
							PropsJson: `{"icon":"refresh-cw","iconOnly":true}`,
						},
					},
				},
				{
					Id:   "gh-run-rail-divider",
					Kind: "divider",
				},
				{
					Id:         "gh-run-rail-jobs",
					Kind:       "check_list",
					DataKey:    jobsDataKey,
					StateKey:   "active_check",
					ClientOnly: true,
					PropsJson:  mustJSON(checkListProps),
				},
			},
		},
	}
	doc.LayoutHash = computeLocalizedLayoutHash(doc, loc)
	return doc
}

func (p *Plugin) buildRunSheetDocument(loc, viewID string, target resolvedRepo, runID int64, isCrossRepo bool) *pluginv1.ViewDocument {
	slug := target.Slug()
	canonicalViewID := firstNonEmpty(viewID, formatRunViewID(slug, runID))
	jobsDataKey := formatRunSliceDataKey(slug, runID, "jobs")
	webURL := fmt.Sprintf("https://%s/%s/actions/runs/%d", target.WebHost(), slug, runID)

	workbenchProps := map[string]any{
		"repo":             slug,
		"runId":            runID,
		"variant":          "workbench",
		"logDataKeyPrefix": fmt.Sprintf("run:%s#%d:job_log:", slug, runID),
		"rerunActionId":    "rerun_workflow_run",
		"webUrl":           webURL,
		"polling": map[string]any{
			"enabled":       true,
			"intervalMs":    activeChecksPollIntervalMs,
			"minIntervalMs": activeJobLogPollMs,
		},
	}
	if isCrossRepo {
		workbenchProps["dataParams"] = map[string]string{"repo": slug}
	}

	doc := &pluginv1.ViewDocument{
		ViewId:       canonicalViewID,
		ChromeMode:   edgeChromeMode,
		StaleAfterMs: defaultViewStaleMs,
		DataRev:      p.computeDetailDataRev(loc, canonicalViewID, slug, fmt.Sprintf("run:%d", runID)),
		Title:        fmt.Sprintf("Action #%d", runID),
		Subtitle:     slug,
		StateJson: mustJSON(map[string]any{
			"repo":           slug,
			"runId":          runID,
			"selectedItemId": canonicalViewID,
		}),
		Root: &pluginv1.ViewNode{
			Id:        "gh-run-sheet-root",
			Kind:      "stack",
			Surface:   "base",
			PropsJson: mustJSON(map[string]any{"imageResolveDataKey": "images:resolve"}),
			Children: []*pluginv1.ViewNode{
				{
					Id:    "gh-run-sheet-toolbar",
					Kind:  "toolbar",
					Label: t(loc, "view.tab_actions", nil),
					Children: []*pluginv1.ViewNode{
						{
							Id:                "gh-run-open-web",
							Kind:              "button",
							Label:             t(loc, "view.open_in_github_btn", nil),
							ActionId:          "open_run_web",
							ActionKind:        "open_link",
							ActionPayloadJson: mustJSON(map[string]string{"url": webURL}),
							Tone:              "default",
						},
					},
				},
				{
					Id:        "gh-run-workbench",
					Kind:      "check_list",
					DataKey:   jobsDataKey,
					StateKey:  "active_check",
					PropsJson: mustJSON(workbenchProps),
				},
			},
		},
	}
	doc.LayoutHash = computeLocalizedLayoutHash(doc, loc)
	return doc
}

func (p *Plugin) parseRepoAndInt64Spec(ctx context.Context, host *pluginsdk.HostClient, loc, spec string) (resolvedRepo, int64, error) {
	s := strings.TrimSpace(spec)
	var owner, repo, idStr string
	if hashIdx := strings.IndexByte(s, '#'); hashIdx > 0 {
		o, r, ok := splitRepoSlug(s[:hashIdx])
		if ok {
			owner, repo = o, r
		}
		idStr = s[hashIdx+1:]
	} else {
		idStr = s
	}
	id, err := strconv.ParseInt(strings.TrimSpace(idStr), 10, 64)
	if err != nil || id <= 0 {
		return resolvedRepo{}, 0, errors.New(t(loc, "checks.err_missing_run_id", nil))
	}
	target, rErr := p.resolveTargetRepo(ctx, host, owner, repo, "")
	if rErr != nil {
		return resolvedRepo{}, 0, rErr
	}
	return target, id, nil
}

func formatRunViewID(slug string, runID int64) string {
	if slug != "" {
		return fmt.Sprintf("run-%s#%d", slug, runID)
	}
	return fmt.Sprintf("run-%d", runID)
}

func formatRunSliceDataKey(slug string, runID int64, subKind string) string {
	if slug != "" {
		return fmt.Sprintf("run:%s#%d:%s", slug, runID, subKind)
	}
	return fmt.Sprintf("run:%d:%s", runID, subKind)
}
