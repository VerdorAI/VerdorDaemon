package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 阻塞等待模式共享常量、ETag 条件轮询与进度构造（PR Checks & Actions Run）
// ==============================

const (
	defaultToolWaitTimeoutSec    = 600              // 阻塞等待默认超时（10 分钟）
	minToolWaitTimeoutSec        = 10               // 调用方可指定的最短阻塞等待超时（秒）
	maxToolWaitTimeoutSec        = 1800             // 阻塞等待硬上限（30 分钟，与 manifest maxTimeoutSec 对齐）
	internalWaitPollInterval     = 10 * time.Second // 内部固定轮询基准间隔（不对模型开放配置，全程走 ETag 304）
	maxInternalWaitPollInterval  = 60 * time.Second // 遵循 GitHub X-Poll-Interval 时的最大退避上限
	defaultNoChecksGraceDuration = 30 * time.Second // 刚推送尚无检查项时的最大启动宽限期
	maxConsecutiveWaitPollErrors = 3                // 已有基线快照时允许连续容忍的瞬态网络错误次数
)

// 以下包级时间勾子仅供单测加速验证，不对任何工具入参或外部配置暴露。
var (
	waitPollIntervalOverride    time.Duration
	waitNoChecksGraceOverride   time.Duration
	waitTimeoutDurationOverride func(timeoutSec int) time.Duration
)

func normalizeToolWaitTimeoutSec(raw int) int {
	if raw <= 0 {
		return defaultToolWaitTimeoutSec
	}
	if raw < minToolWaitTimeoutSec {
		return minToolWaitTimeoutSec
	}
	if raw > maxToolWaitTimeoutSec {
		return maxToolWaitTimeoutSec
	}
	return raw
}

func resolveToolWaitTimeoutDuration(timeoutSec int) time.Duration {
	if waitTimeoutDurationOverride != nil {
		if d := waitTimeoutDurationOverride(timeoutSec); d > 0 {
			return d
		}
	}
	return time.Duration(timeoutSec) * time.Second
}

func resolveNoChecksGraceDuration() time.Duration {
	if waitNoChecksGraceOverride > 0 {
		return waitNoChecksGraceOverride
	}
	return defaultNoChecksGraceDuration
}

// nextWaitPollDelay 依据内部固定基准节拍与 GitHub 响应头 X-Poll-Interval 计算下一次条件轮询等待时长。
func nextWaitPollDelay(tracker *httpProbeTracker) time.Duration {
	if waitPollIntervalOverride > 0 {
		return waitPollIntervalOverride
	}
	delay := internalWaitPollInterval
	if tracker != nil {
		if sec := tracker.maxPollIntervalSec(); sec > 0 {
			suggested := time.Duration(sec) * time.Second
			if suggested > delay {
				delay = suggested
			}
			if delay > maxInternalWaitPollInterval {
				delay = maxInternalWaitPollInterval
			}
		}
	}
	return delay
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func formatElapsedShort(locale string, d time.Duration) string {
	sec := max(0, int(d.Round(time.Second)/time.Second))
	if sec < 60 {
		return localizedPair(locale, fmt.Sprintf("已等待 %ds", sec), fmt.Sprintf("Waited %ds", sec))
	}
	mins := sec / 60
	rem := sec % 60
	if rem == 0 {
		return localizedPair(locale, fmt.Sprintf("已等待 %dm", mins), fmt.Sprintf("Waited %dm", mins))
	}
	return localizedPair(locale, fmt.Sprintf("已等待 %dm%ds", mins, rem), fmt.Sprintf("Waited %dm%ds", mins, rem))
}

func calcRunningPercent(completed, total int) int32 {
	if total <= 0 {
		return 15
	}
	pct := (completed * 100) / total
	if pct < 5 {
		pct = 5
	}
	if pct > 95 {
		pct = 95
	}
	return int32(pct)
}

func countCheckRunStates(runs []ghCheckRun) (passed, failed, pending int) {
	for _, r := range runs {
		if !strings.EqualFold(strings.TrimSpace(r.Status), "completed") {
			pending++
			continue
		}
		switch strings.ToLower(strings.TrimSpace(r.Conclusion)) {
		case "success", "neutral", "skipped":
			passed++
		default:
			failed++
		}
	}
	return passed, failed, pending
}

func isWorkflowRunTerminal(run *ghWorkflowRun) bool {
	if run == nil {
		return false
	}
	st := strings.ToLower(strings.TrimSpace(run.Status))
	if st == "completed" {
		return true
	}
	// 兜底识别某些端点直接把终态结论写入 status 的情况。
	switch st {
	case "success", "failure", "cancelled", "skipped", "timed_out", "neutral", "stale", "startup_failure", "action_required":
		return true
	default:
		return false
	}
}

func countActionJobStates(jobs []ghActionJob) (passed, failed, pending int) {
	for _, job := range jobs {
		if !strings.EqualFold(strings.TrimSpace(job.Status), "completed") {
			pending++
			continue
		}
		switch strings.ToLower(strings.TrimSpace(job.Conclusion)) {
		case "success", "neutral", "skipped":
			passed++
		default:
			failed++
		}
	}
	return passed, failed, pending
}

func activeActionJobStepDetail(job ghActionJob) string {
	for _, st := range job.Steps {
		if strings.EqualFold(strings.TrimSpace(st.Status), "in_progress") && strings.TrimSpace(st.Name) != "" {
			return strings.TrimSpace(st.Name)
		}
	}
	if strings.EqualFold(strings.TrimSpace(job.Status), "completed") {
		return strings.TrimSpace(job.Conclusion)
	}
	return strings.TrimSpace(job.Status)
}

// ==============================
// PR Checks 统一执行与阻塞等待（get_pr_checks / gh check / gh pr checks）
// ==============================

type prChecksExecParams struct {
	Owner                       string
	Repo                        string
	Number                      int
	Ref                         string
	Wait                        bool
	TimeoutSeconds              int
	IncludeCommitStatuses       bool
	AutoDiscoverCurrentBranchPR bool
}

func (p *Plugin) fetchCombinedPRChecks(
	ctx context.Context,
	host *pluginsdk.HostClient,
	owner, repo, ref string,
	includeCommitStatuses bool,
) ([]ghCheckRun, int, error) {
	if !includeCommitStatuses {
		runs, err := p.fetchCheckRuns(ctx, host, owner, repo, ref)
		if err != nil {
			return nil, 0, err
		}
		return runs.CheckRuns, runs.TotalCount, nil
	}

	var (
		checkRuns  *ghCheckRunsResp
		runsErr    error
		statusResp ghCommitStatusResp
		statusErr  error
		wg         sync.WaitGroup
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		checkRuns, runsErr = p.fetchCheckRuns(ctx, host, owner, repo, ref)
	}()
	go func() {
		defer wg.Done()
		apiPath := fmt.Sprintf("repos/%s/%s/commits/%s/status", url.PathEscape(owner), url.PathEscape(repo), url.PathEscape(ref))
		statusErr = p.githubGetPath(ctx, host, apiPath, &statusResp)
	}()
	wg.Wait()

	if runsErr != nil && statusErr != nil {
		return nil, 0, runsErr
	}
	merged := make([]ghCheckRun, 0)
	if checkRuns != nil {
		merged = append(merged, checkRuns.CheckRuns...)
	}
	if statusErr == nil {
		for _, st := range statusResp.Statuses {
			rawState := strings.ToLower(strings.TrimSpace(st.State))
			runStatus := "completed"
			conclusion := rawState
			if rawState == "pending" || rawState == "expected" {
				runStatus = "in_progress"
				conclusion = ""
			}
			merged = append(merged, ghCheckRun{
				Name:       st.Context,
				Status:     runStatus,
				Conclusion: conclusion,
				HTMLURL:    st.TargetURL,
			})
		}
	}
	total := len(merged)
	if checkRuns != nil && checkRuns.TotalCount > total {
		total = checkRuns.TotalCount
	}
	return merged, total, nil
}

func (p *Plugin) executePRChecks(
	ctx context.Context,
	host *pluginsdk.HostClient,
	sessionID string,
	params prChecksExecParams,
) (*pluginv1.CallToolResponse, error) {
	loc := pluginsdk.LocaleFromContext(ctx)

	step1Headline := localizedPair(loc, "正在定位目标分支与最新提交", "Resolving target branch and latest commit")
	if params.Number > 0 {
		step1Headline = localizedPair(
			loc,
			fmt.Sprintf("正在定位 PR #%d 最新提交", params.Number),
			fmt.Sprintf("Resolving latest commit for PR #%d", params.Number),
		)
	}
	step2Label := localizedPair(loc, "查询检查流水线状态", "Querying check runs")
	if params.Wait {
		step2Label = localizedPair(loc, "轮询等待检查到达终态", "Waiting for checks to finish")
	}
	reportGitHubProgress(ctx, host, &pluginv1.ReportToolProgressRequest{
		Headline:    step1Headline,
		Icon:        "activity",
		Tone:        "primary",
		Spinning:    boolPtr(true),
		Percent:     int32Ptr(15),
		CurrentStep: 1,
		TotalSteps:  2,
		Steps: []*pluginv1.PluginTimelineProgressStep{
			{Id: "resolve", Label: step1Headline, Status: "running"},
			{Id: "checks", Label: step2Label, Status: "pending"},
		},
	})

	target, err := p.resolveTargetRepo(ctx, host, params.Owner, params.Repo, "")
	if err != nil {
		return toolErr(err.Error()), nil
	}

	ref := strings.TrimSpace(params.Ref)
	prNumber := params.Number
	var trackedPR *ghPullRequest
	if prNumber > 0 {
		pr, pErr := p.fetchPullRequest(ctx, host, target.Owner, target.Repo, prNumber)
		if pErr != nil {
			return toolErr(pErr.Error()), nil
		}
		trackedPR = pr
		if ref == "" {
			ref = firstNonEmpty(strings.TrimSpace(pr.Head.SHA), strings.TrimSpace(pr.Head.Ref))
		}
	} else if params.AutoDiscoverCurrentBranchPR && ref == "" && target.Branch != "" {
		if prs, pErr := p.fetchPullRequests(ctx, host, target.Owner, target.Repo, "open", 5, target.Owner+":"+target.Branch); pErr == nil && len(prs) > 0 {
			trackedPR = &prs[0]
			prNumber = prs[0].Number
			ref = firstNonEmpty(strings.TrimSpace(prs[0].Head.SHA), strings.TrimSpace(target.HeadSHA), strings.TrimSpace(target.Branch))
		}
	}
	if ref == "" {
		ref = firstNonEmpty(strings.TrimSpace(target.HeadSHA), strings.TrimSpace(target.Branch))
	}
	if ref == "" {
		return toolErr(t(loc, "tools.err_missing_ref", nil)), nil
	}

	if trackedPR != nil {
		p.autoTrackMCPEntity(ctx, host, sessionID, buildPRBoardTrack(target, trackedPR))
	} else if ghCommitSHARe.MatchString(ref) {
		p.autoTrackMCPEntity(ctx, host, sessionID, buildCommitBoardTrack(target, ref, "", ""))
	}

	if !params.Wait {
		step2Headline := localizedPair(loc, "正在查询检查流水线状态", "Querying CI check runs")
		reportGitHubProgress(ctx, host, &pluginv1.ReportToolProgressRequest{
			Headline:    step2Headline,
			DetailText:  fmt.Sprintf("%s · %s", target.Slug(), shortGitRef(ref)),
			Icon:        "activity",
			Tone:        "primary",
			Spinning:    boolPtr(true),
			Percent:     int32Ptr(65),
			CurrentStep: 2,
			TotalSteps:  2,
			Steps: []*pluginv1.PluginTimelineProgressStep{
				{Id: "resolve", Label: step1Headline, Status: "done", Detail: shortGitRef(ref)},
				{Id: "checks", Label: step2Headline, Status: "running"},
			},
		})

		runs, totalCount, fetchErr := p.fetchCombinedPRChecks(ctx, host, target.Owner, target.Repo, ref, params.IncludeCommitStatuses)
		if fetchErr != nil {
			return toolErr(fetchErr.Error()), nil
		}
		return buildPRChecksToolResponse(loc, target.Slug(), trackedPR, prNumber, ref, runs, totalCount, false, false, 0, 0, 1), nil
	}

	// 阻塞等待模式：全程使用 withConditionalRevalidate 保证 If-None-Match ETag 条件请求（304 免主配额）。
	timeoutSec := normalizeToolWaitTimeoutSec(params.TimeoutSeconds)
	timeoutDur := resolveToolWaitTimeoutDuration(timeoutSec)
	noChecksGrace := resolveNoChecksGraceDuration()
	startedAt := time.Now()
	deadline := startedAt.Add(timeoutDur)

	var (
		latestRuns        []ghCheckRun
		latestTotal       int
		hasSnapshot       bool
		pollCount         int
		consecutiveErrors int
		timedOut          bool
	)

	for {
		if err := ctx.Err(); err != nil {
			return toolErr(err.Error()), nil
		}
		pollCtx, tracker := withHTTPProbeTracker(withConditionalRevalidate(ctx))
		runs, totalCount, fetchErr := p.fetchCombinedPRChecks(pollCtx, host, target.Owner, target.Repo, ref, params.IncludeCommitStatuses)
		pollCount++
		if fetchErr != nil {
			if ctx.Err() != nil {
				return toolErr(ctx.Err().Error()), nil
			}
			consecutiveErrors++
			if !hasSnapshot || consecutiveErrors > maxConsecutiveWaitPollErrors {
				return toolErr(fetchErr.Error()), nil
			}
		} else {
			consecutiveErrors = 0
			latestRuns = runs
			latestTotal = totalCount
			hasSnapshot = true
		}

		elapsed := time.Since(startedAt)
		passed, failed, pending := countCheckRunStates(latestRuns)

		// 终态判据：已有检查项且无 pending，或超过启动宽限期仍无任何检查项。
		if len(latestRuns) > 0 && pending == 0 {
			break
		}
		if len(latestRuns) == 0 && elapsed >= noChecksGrace {
			break
		}

		remaining := time.Until(deadline)
		if remaining <= 0 {
			timedOut = true
			break
		}

		reportPRChecksWaitProgress(ctx, host, loc, target.Slug(), prNumber, ref, latestRuns, passed, failed, pending, elapsed)

		delay := nextWaitPollDelay(tracker)
		if delay > remaining {
			delay = remaining
		}
		if err := sleepWithContext(ctx, delay); err != nil {
			return toolErr(err.Error()), nil
		}
	}

	elapsedSec := int(time.Since(startedAt).Round(time.Second) / time.Second)
	if pollCount > 1 {
		viewID := "main"
		if prNumber > 0 {
			viewID = formatPRViewID(target.Slug(), prNumber)
		}
		p.emitMutationRefresh(ctx, host, sessionID, viewID, "", true)
	}
	return buildPRChecksToolResponse(loc, target.Slug(), trackedPR, prNumber, ref, latestRuns, latestTotal, true, timedOut, timeoutSec, elapsedSec, pollCount), nil
}

func reportPRChecksWaitProgress(
	ctx context.Context,
	host *pluginsdk.HostClient,
	locale, repoSlug string,
	prNumber int,
	ref string,
	runs []ghCheckRun,
	passed, failed, pending int,
	elapsed time.Duration,
) {
	headline := localizedPair(locale, fmt.Sprintf("正在等待 %s 检查完成", shortGitRef(ref)), fmt.Sprintf("Waiting for %s checks", shortGitRef(ref)))
	if prNumber > 0 {
		headline = localizedPair(locale, fmt.Sprintf("正在等待 PR #%d 检查完成", prNumber), fmt.Sprintf("Waiting for PR #%d checks", prNumber))
	}
	if len(runs) == 0 {
		headline = localizedPair(locale, "正在等待检查流水线启动", "Waiting for CI checks to start")
		if prNumber > 0 {
			headline = localizedPair(locale, fmt.Sprintf("正在等待 PR #%d 检查启动", prNumber), fmt.Sprintf("Waiting for PR #%d checks to start", prNumber))
		}
	}

	tone := "amber"
	switch {
	case failed > 0:
		tone = "destructive"
	case len(runs) == 0:
		tone = "primary"
	case pending > 0:
		tone = "amber"
	default:
		tone = "done"
	}

	var badges []*pluginv1.PluginTimelineBadge
	if passed > 0 {
		badges = append(badges, &pluginv1.PluginTimelineBadge{
			Label: localizedPair(locale, fmt.Sprintf("%d 通过", passed), fmt.Sprintf("%d passed", passed)),
			Tone:  "done",
		})
	}
	if pending > 0 {
		badges = append(badges, &pluginv1.PluginTimelineBadge{
			Label: localizedPair(locale, fmt.Sprintf("%d 进行中", pending), fmt.Sprintf("%d running", pending)),
			Tone:  "amber",
		})
	}
	if failed > 0 {
		badges = append(badges, &pluginv1.PluginTimelineBadge{
			Label: localizedPair(locale, fmt.Sprintf("%d 失败", failed), fmt.Sprintf("%d failed", failed)),
			Tone:  "destructive",
		})
	}

	steps := buildPRChecksProgressSteps(runs)
	doneCount := passed + failed
	reportGitHubProgress(ctx, host, &pluginv1.ReportToolProgressRequest{
		Headline:    headline,
		DetailText:  fmt.Sprintf("%s · %s · %s", repoSlug, shortGitRef(ref), formatElapsedShort(locale, elapsed)),
		Icon:        "activity",
		Tone:        tone,
		Spinning:    boolPtr(true),
		Percent:     int32Ptr(calcRunningPercent(doneCount, len(runs))),
		CurrentStep: uint32(min(max(doneCount, 1), max(len(runs), 1))),
		TotalSteps:  uint32(max(len(runs), 1)),
		Badges:      badges,
		Steps:       steps,
	})
}

func buildPRChecksProgressSteps(runs []ghCheckRun) []*pluginv1.PluginTimelineProgressStep {
	if len(runs) == 0 {
		return nil
	}
	// 优先展示进行中 → 失败 → 排队 → 已通过（最多 6 条，符合 HostCallbackHub 上限）。
	buckets := [4][]*pluginv1.PluginTimelineProgressStep{}
	for idx, r := range runs {
		name := strings.TrimSpace(r.Name)
		if name == "" {
			continue
		}
		st := strings.ToLower(strings.TrimSpace(r.Status))
		conc := strings.ToLower(strings.TrimSpace(r.Conclusion))
		stepID := fmt.Sprintf("chk-%d", idx)
		switch {
		case st == "in_progress":
			buckets[0] = append(buckets[0], &pluginv1.PluginTimelineProgressStep{Id: stepID, Label: name, Status: "running", Detail: "in_progress"})
		case st != "completed":
			buckets[2] = append(buckets[2], &pluginv1.PluginTimelineProgressStep{Id: stepID, Label: name, Status: "pending", Detail: firstNonEmpty(st, "queued")})
		case conc == "success" || conc == "neutral" || conc == "skipped":
			buckets[3] = append(buckets[3], &pluginv1.PluginTimelineProgressStep{Id: stepID, Label: name, Status: "done", Detail: conc})
		default:
			buckets[1] = append(buckets[1], &pluginv1.PluginTimelineProgressStep{Id: stepID, Label: name, Status: "failed", Detail: firstNonEmpty(conc, "failed")})
		}
	}
	out := make([]*pluginv1.PluginTimelineProgressStep, 0, 6)
	for _, b := range buckets {
		for _, step := range b {
			out = append(out, step)
			if len(out) >= 6 {
				return out
			}
		}
	}
	return out
}

func buildPRChecksToolResponse(
	locale, repoSlug string,
	pr *ghPullRequest,
	prNumber int,
	ref string,
	runs []ghCheckRun,
	totalCount int,
	waited, timedOut bool,
	timeoutSec, elapsedSec, pollCount int,
) *pluginv1.CallToolResponse {
	summary := summarizeCheckRuns(runs, locale)
	_, _, pending := countCheckRunStates(runs)
	out := map[string]any{
		"repo":        repoSlug,
		"ref":         ref,
		"total_count": totalCount,
		"summary":     summary.Text,
		"tone":        summary.Tone,
		"completed":   !timedOut && pending == 0,
		"checks":      runs,
	}
	if pr != nil {
		out["pr_number"] = pr.Number
		out["pr_title"] = pr.Title
		out["pr_url"] = pr.HTMLURL
	} else if prNumber > 0 {
		out["pr_number"] = prNumber
	}
	if waited {
		out["waited"] = true
		out["timed_out"] = timedOut
		out["timeout_seconds"] = timeoutSec
		out["elapsed_seconds"] = elapsedSec
		out["poll_count"] = pollCount
	}
	resp := toolJSON(out)
	resp.TimelineCard = buildPRChecksTimelineCardWithWait(locale, repoSlug, prNumber, ref, runs, waited, timedOut)
	return resp
}

func buildPRChecksTimelineCardWithWait(
	locale, repoSlug string,
	prNumber int,
	ref string,
	runs []ghCheckRun,
	waited, timedOut bool,
) *pluginv1.PluginTimelineCard {
	card := buildPRChecksTimelineCard(locale, repoSlug, prNumber, ref, runs)
	if !waited || !timedOut || card == nil {
		return card
	}
	if prNumber > 0 {
		card.Title = localizedPair(locale, fmt.Sprintf("等待 PR #%d 检查超时", prNumber), fmt.Sprintf("Timed out waiting for PR #%d checks", prNumber))
	} else {
		card.Title = localizedPair(locale, fmt.Sprintf("等待 %s 检查超时", shortGitRef(ref)), fmt.Sprintf("Timed out waiting for %s checks", shortGitRef(ref)))
	}
	card.Icon = "clock"
	card.Tone = "amber"
	timeoutBadge := &pluginv1.PluginTimelineBadge{
		Label: localizedPair(locale, "等待超时", "Timed out"),
		Tone:  "amber",
	}
	card.Badges = append([]*pluginv1.PluginTimelineBadge{timeoutBadge}, card.Badges...)
	if len(card.Badges) > 4 {
		card.Badges = card.Badges[:4]
	}
	return card
}

// ==============================
// Actions Run 专用工具与阻塞等待（get_action_run / gh run view / gh run watch）
// ==============================

type actionRunExecParams struct {
	Owner          string
	Repo           string
	RunID          int64
	Branch         string
	Workflow       string
	Wait           bool
	TimeoutSeconds int
}

func (p *Plugin) toolGetActionRun(ctx context.Context, host *pluginsdk.HostClient, sessionID, inputJSON string) (*pluginv1.CallToolResponse, error) {
	var in struct {
		Owner          string `json:"owner"`
		Repo           string `json:"repo"`
		RunID          int64  `json:"run_id"`
		RunIDCamel     int64  `json:"runId"`
		Branch         string `json:"branch"`
		Workflow       string `json:"workflow"`
		Wait           bool   `json:"wait"`
		TimeoutSeconds int    `json:"timeout_seconds"`
		TimeoutCamel   int    `json:"timeoutSeconds"`
	}
	_ = json.Unmarshal([]byte(inputJSON), &in)
	runID := in.RunID
	if runID <= 0 {
		runID = in.RunIDCamel
	}
	timeoutSec := in.TimeoutSeconds
	if timeoutSec <= 0 {
		timeoutSec = in.TimeoutCamel
	}
	return p.executeActionRun(ctx, host, sessionID, actionRunExecParams{
		Owner:          in.Owner,
		Repo:           in.Repo,
		RunID:          runID,
		Branch:         in.Branch,
		Workflow:       in.Workflow,
		Wait:           in.Wait,
		TimeoutSeconds: timeoutSec,
	})
}

func (p *Plugin) resolveLatestWorkflowRunID(
	ctx context.Context,
	host *pluginsdk.HostClient,
	owner, repo, branch, workflow string,
) (int64, error) {
	q := url.Values{}
	q.Set("per_page", "1")
	if b := strings.TrimSpace(branch); b != "" {
		q.Set("branch", b)
	}
	suffix := "/actions/runs"
	if wf := strings.TrimSpace(workflow); wf != "" {
		suffix = fmt.Sprintf("/actions/workflows/%s/runs", url.PathEscape(wf))
	}
	var listResp ghWorkflowRunsResp
	if err := p.githubGetPath(ctx, host, buildRepoPath(owner, repo, suffix, q), &listResp); err != nil {
		return 0, err
	}
	if len(listResp.WorkflowRuns) == 0 || listResp.WorkflowRuns[0].ID <= 0 {
		return 0, errors.New(t(pluginsdk.LocaleFromContext(ctx), "client.err_not_found", nil))
	}
	return listResp.WorkflowRuns[0].ID, nil
}

func (p *Plugin) fetchWorkflowRunAndJobs(
	ctx context.Context,
	host *pluginsdk.HostClient,
	owner, repo string,
	runID int64,
) (*ghWorkflowRun, []ghActionJob, error) {
	var (
		run     *ghWorkflowRun
		jobs    []ghActionJob
		runErr  error
		jobsErr error
		wg      sync.WaitGroup
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		run, runErr = p.fetchSingleWorkflowRun(ctx, host, owner, repo, runID)
	}()
	go func() {
		defer wg.Done()
		jobs, jobsErr = p.fetchWorkflowRunJobs(ctx, host, owner, repo, runID)
	}()
	wg.Wait()
	if runErr != nil {
		return nil, nil, runErr
	}
	if jobsErr != nil {
		jobs = nil
	}
	return run, jobs, nil
}

func (p *Plugin) executeActionRun(
	ctx context.Context,
	host *pluginsdk.HostClient,
	sessionID string,
	params actionRunExecParams,
) (*pluginv1.CallToolResponse, error) {
	loc := pluginsdk.LocaleFromContext(ctx)

	step1Headline := localizedPair(loc, "正在定位最新 Actions 运行记录", "Resolving latest Actions workflow run")
	if params.RunID > 0 {
		step1Headline = localizedPair(
			loc,
			fmt.Sprintf("正在定位 Actions 运行 #%d", params.RunID),
			fmt.Sprintf("Resolving Actions run #%d", params.RunID),
		)
	}
	step2Label := localizedPair(loc, "查询工作流与 Jobs 状态", "Querying workflow run and jobs")
	if params.Wait {
		step2Label = localizedPair(loc, "轮询等待工作流到达终态", "Waiting for workflow run to complete")
	}
	reportGitHubProgress(ctx, host, &pluginv1.ReportToolProgressRequest{
		Headline:    step1Headline,
		Icon:        "play",
		Tone:        "primary",
		Spinning:    boolPtr(true),
		Percent:     int32Ptr(15),
		CurrentStep: 1,
		TotalSteps:  2,
		Steps: []*pluginv1.PluginTimelineProgressStep{
			{Id: "resolve", Label: step1Headline, Status: "running"},
			{Id: "run", Label: step2Label, Status: "pending"},
		},
	})

	target, err := p.resolveTargetRepo(ctx, host, params.Owner, params.Repo, "")
	if err != nil {
		return toolErr(err.Error()), nil
	}

	runID := params.RunID
	if runID <= 0 {
		resolveCtx := ctx
		if params.Wait {
			resolveCtx = withConditionalRevalidate(ctx)
		}
		resolvedID, rErr := p.resolveLatestWorkflowRunID(resolveCtx, host, target.Owner, target.Repo, params.Branch, params.Workflow)
		if rErr != nil {
			return toolErr(rErr.Error()), nil
		}
		runID = resolvedID
	}

	if !params.Wait {
		step2Headline := localizedPair(loc, fmt.Sprintf("正在读取 Actions #%d 详情", runID), fmt.Sprintf("Fetching Actions run #%d", runID))
		reportGitHubProgress(ctx, host, &pluginv1.ReportToolProgressRequest{
			Headline:    step2Headline,
			DetailText:  target.Slug(),
			Icon:        "play",
			Tone:        "primary",
			Spinning:    boolPtr(true),
			Percent:     int32Ptr(65),
			CurrentStep: 2,
			TotalSteps:  2,
			Steps: []*pluginv1.PluginTimelineProgressStep{
				{Id: "resolve", Label: step1Headline, Status: "done", Detail: fmt.Sprintf("#%d", runID)},
				{Id: "run", Label: step2Headline, Status: "running"},
			},
		})
		run, jobs, fErr := p.fetchWorkflowRunAndJobs(ctx, host, target.Owner, target.Repo, runID)
		if fErr != nil {
			return toolErr(fErr.Error()), nil
		}
		p.autoTrackMCPEntity(ctx, host, sessionID, buildRunBoardTrack(target, run))
		return buildActionRunToolResponse(loc, target.Slug(), run, jobs, false, false, 0, 0, 1), nil
	}

	// 阻塞等待模式：全程使用 withConditionalRevalidate 保证 If-None-Match ETag 304 免主配额。
	timeoutSec := normalizeToolWaitTimeoutSec(params.TimeoutSeconds)
	timeoutDur := resolveToolWaitTimeoutDuration(timeoutSec)
	startedAt := time.Now()
	deadline := startedAt.Add(timeoutDur)

	var (
		latestRun         *ghWorkflowRun
		latestJobs        []ghActionJob
		hasSnapshot       bool
		trackedInitial    bool
		pollCount         int
		consecutiveErrors int
		timedOut          bool
	)

	for {
		if err := ctx.Err(); err != nil {
			return toolErr(err.Error()), nil
		}
		pollCtx, tracker := withHTTPProbeTracker(withConditionalRevalidate(ctx))
		run, jobs, fErr := p.fetchWorkflowRunAndJobs(pollCtx, host, target.Owner, target.Repo, runID)
		pollCount++
		if fErr != nil {
			if ctx.Err() != nil {
				return toolErr(ctx.Err().Error()), nil
			}
			consecutiveErrors++
			if !hasSnapshot || consecutiveErrors > maxConsecutiveWaitPollErrors {
				return toolErr(fErr.Error()), nil
			}
		} else {
			consecutiveErrors = 0
			latestRun = run
			latestJobs = jobs
			hasSnapshot = true
			if !trackedInitial && latestRun != nil {
				trackedInitial = true
				p.autoTrackMCPEntity(ctx, host, sessionID, buildRunBoardTrack(target, latestRun))
			}
		}

		if isWorkflowRunTerminal(latestRun) {
			break
		}

		remaining := time.Until(deadline)
		if remaining <= 0 {
			timedOut = true
			break
		}

		elapsed := time.Since(startedAt)
		reportActionRunWaitProgress(ctx, host, loc, target.Slug(), latestRun, latestJobs, elapsed)

		delay := nextWaitPollDelay(tracker)
		if delay > remaining {
			delay = remaining
		}
		if err := sleepWithContext(ctx, delay); err != nil {
			return toolErr(err.Error()), nil
		}
	}

	elapsedSec := int(time.Since(startedAt).Round(time.Second) / time.Second)
	if latestRun != nil {
		p.autoTrackMCPEntity(ctx, host, sessionID, buildRunBoardTrack(target, latestRun))
	}
	if pollCount > 1 && latestRun != nil {
		p.emitMutationRefresh(ctx, host, sessionID, formatRunViewID(target.Slug(), latestRun.ID), "", true)
	}
	return buildActionRunToolResponse(loc, target.Slug(), latestRun, latestJobs, true, timedOut, timeoutSec, elapsedSec, pollCount), nil
}

func actionRunDisplayLabel(run *ghWorkflowRun) string {
	if run == nil {
		return "Action"
	}
	if run.RunNumber > 0 {
		if name := strings.TrimSpace(run.Name); name != "" {
			return fmt.Sprintf("%s #%d", name, run.RunNumber)
		}
		return fmt.Sprintf("Action #%d", run.RunNumber)
	}
	if name := strings.TrimSpace(run.Name); name != "" {
		return fmt.Sprintf("%s #%d", name, run.ID)
	}
	return fmt.Sprintf("Action #%d", run.ID)
}

func reportActionRunWaitProgress(
	ctx context.Context,
	host *pluginsdk.HostClient,
	locale, repoSlug string,
	run *ghWorkflowRun,
	jobs []ghActionJob,
	elapsed time.Duration,
) {
	runLabel := actionRunDisplayLabel(run)
	passed, failed, pending := countActionJobStates(jobs)

	tone := "amber"
	if failed > 0 {
		tone = "destructive"
	}

	var badges []*pluginv1.PluginTimelineBadge
	if passed > 0 {
		badges = append(badges, &pluginv1.PluginTimelineBadge{
			Label: localizedPair(locale, fmt.Sprintf("%d 通过", passed), fmt.Sprintf("%d passed", passed)),
			Tone:  "done",
		})
	}
	if pending > 0 {
		badges = append(badges, &pluginv1.PluginTimelineBadge{
			Label: localizedPair(locale, fmt.Sprintf("%d 运行中", pending), fmt.Sprintf("%d running", pending)),
			Tone:  "amber",
		})
	}
	if failed > 0 {
		badges = append(badges, &pluginv1.PluginTimelineBadge{
			Label: localizedPair(locale, fmt.Sprintf("%d 失败", failed), fmt.Sprintf("%d failed", failed)),
			Tone:  "destructive",
		})
	}

	steps := buildActionJobsProgressSteps(jobs)
	doneCount := passed + failed
	_, statusBadge, _ := workflowRunSemanticIconAndBadge(locale, run)
	reportGitHubProgress(ctx, host, &pluginv1.ReportToolProgressRequest{
		Headline:    localizedPair(locale, fmt.Sprintf("正在等待 %s 完成", runLabel), fmt.Sprintf("Waiting for %s", runLabel)),
		DetailText:  fmt.Sprintf("%s · %s · %s", repoSlug, statusBadge, formatElapsedShort(locale, elapsed)),
		Icon:        "play",
		Tone:        tone,
		Spinning:    boolPtr(true),
		Percent:     int32Ptr(calcRunningPercent(doneCount, len(jobs))),
		CurrentStep: uint32(min(max(doneCount, 1), max(len(jobs), 1))),
		TotalSteps:  uint32(max(len(jobs), 1)),
		Badges:      badges,
		Steps:       steps,
	})
}

func buildActionJobsProgressSteps(jobs []ghActionJob) []*pluginv1.PluginTimelineProgressStep {
	if len(jobs) == 0 {
		return nil
	}
	buckets := [4][]*pluginv1.PluginTimelineProgressStep{}
	for idx, job := range jobs {
		name := strings.TrimSpace(job.Name)
		if name == "" {
			continue
		}
		st := strings.ToLower(strings.TrimSpace(job.Status))
		conc := strings.ToLower(strings.TrimSpace(job.Conclusion))
		stepID := fmt.Sprintf("job-%d", idx)
		detail := activeActionJobStepDetail(job)
		switch {
		case st == "in_progress":
			buckets[0] = append(buckets[0], &pluginv1.PluginTimelineProgressStep{Id: stepID, Label: name, Status: "running", Detail: detail})
		case st != "completed":
			buckets[2] = append(buckets[2], &pluginv1.PluginTimelineProgressStep{Id: stepID, Label: name, Status: "pending", Detail: firstNonEmpty(detail, "queued")})
		case conc == "success" || conc == "neutral" || conc == "skipped":
			buckets[3] = append(buckets[3], &pluginv1.PluginTimelineProgressStep{Id: stepID, Label: name, Status: "done", Detail: conc})
		default:
			buckets[1] = append(buckets[1], &pluginv1.PluginTimelineProgressStep{Id: stepID, Label: name, Status: "failed", Detail: firstNonEmpty(conc, "failed")})
		}
	}
	out := make([]*pluginv1.PluginTimelineProgressStep, 0, 6)
	for _, b := range buckets {
		for _, step := range b {
			out = append(out, step)
			if len(out) >= 6 {
				return out
			}
		}
	}
	return out
}

func buildActionRunToolResponse(
	locale, repoSlug string,
	run *ghWorkflowRun,
	jobs []ghActionJob,
	waited, timedOut bool,
	timeoutSec, elapsedSec, pollCount int,
) *pluginv1.CallToolResponse {
	dispState := workflowRunDisplayState(run)
	_, stateLabel, rawTone := workflowRunSemanticIconAndBadge(locale, run)
	tone := rawTone
	if tone == "primary" {
		tone = "done"
	}
	if timedOut {
		tone = "amber"
	}

	out := map[string]any{
		"repo":          repoSlug,
		"run_id":        run.ID,
		"run_number":    run.RunNumber,
		"status":        run.Status,
		"conclusion":    run.Conclusion,
		"display_state": dispState,
		"summary":       stateLabel,
		"tone":          tone,
		"completed":     !timedOut && isWorkflowRunTerminal(run),
		"run":           run,
		"jobs":          jobs,
	}
	if waited {
		out["waited"] = true
		out["timed_out"] = timedOut
		out["timeout_seconds"] = timeoutSec
		out["elapsed_seconds"] = elapsedSec
		out["poll_count"] = pollCount
	}
	resp := toolJSON(out)
	resp.TimelineCard = buildActionRunTimelineCard(locale, repoSlug, run, jobs, waited, timedOut)
	return resp
}

func buildActionRunTimelineCard(
	locale, repoSlug string,
	run *ghWorkflowRun,
	jobs []ghActionJob,
	waited, timedOut bool,
) *pluginv1.PluginTimelineCard {
	runLabel := actionRunDisplayLabel(run)
	dispState := workflowRunDisplayState(run)
	passed, failed, pending := countActionJobStates(jobs)

	icon := "play"
	tone := "done"
	title := localizedPair(locale, fmt.Sprintf("已查询 %s", runLabel), fmt.Sprintf("Inspected %s", runLabel))
	switch {
	case timedOut:
		icon = "clock"
		tone = "amber"
		title = localizedPair(locale, fmt.Sprintf("等待 %s 超时", runLabel), fmt.Sprintf("Timed out waiting for %s", runLabel))
	case dispState == "success":
		icon = "check-circle"
		tone = "done"
		if waited {
			title = localizedPair(locale, fmt.Sprintf("%s 已通过", runLabel), fmt.Sprintf("%s succeeded", runLabel))
		}
	case dispState == "failure" || dispState == "timed_out" || dispState == "action_required" || dispState == "startup_failure":
		icon = "x-circle"
		tone = "destructive"
		if waited {
			title = localizedPair(locale, fmt.Sprintf("%s 执行失败", runLabel), fmt.Sprintf("%s failed", runLabel))
		}
	case dispState == "cancelled" || dispState == "skipped" || dispState == "neutral" || dispState == "stale":
		icon = "alert-triangle"
		tone = "muted"
		if waited {
			title = localizedPair(locale, fmt.Sprintf("%s 已结束", runLabel), fmt.Sprintf("%s finished", runLabel))
		}
	default:
		icon = "clock"
		tone = "amber"
	}

	var badges []*pluginv1.PluginTimelineBadge
	if timedOut {
		badges = append(badges, &pluginv1.PluginTimelineBadge{
			Label: localizedPair(locale, "等待超时", "Timed out"),
			Tone:  "amber",
		})
	}
	if len(jobs) > 0 {
		if passed > 0 {
			badges = append(badges, &pluginv1.PluginTimelineBadge{
				Label: localizedPair(locale, fmt.Sprintf("%d 通过", passed), fmt.Sprintf("%d passed", passed)),
				Tone:  "done",
			})
		}
		if failed > 0 {
			badges = append(badges, &pluginv1.PluginTimelineBadge{
				Label: localizedPair(locale, fmt.Sprintf("%d 失败", failed), fmt.Sprintf("%d failed", failed)),
				Tone:  "destructive",
			})
		}
		if pending > 0 {
			badges = append(badges, &pluginv1.PluginTimelineBadge{
				Label: localizedPair(locale, fmt.Sprintf("%d 进行中", pending), fmt.Sprintf("%d running", pending)),
				Tone:  "amber",
			})
		}
	} else {
		_, stateLabel, _ := workflowRunSemanticIconAndBadge(locale, run)
		badges = append(badges, &pluginv1.PluginTimelineBadge{
			Label: stateLabel,
			Tone:  tone,
		})
	}
	if len(badges) > 4 {
		badges = badges[:4]
	}

	var actions []*pluginv1.PluginTimelineAction
	if repoSlug != "" && run != nil && run.ID > 0 {
		actions = append(actions, &pluginv1.PluginTimelineAction{
			Id:          "open_action_run",
			Label:       localizedPair(locale, "查看流水线", "Open Run"),
			Icon:        "play",
			Tone:        "primary",
			Kind:        "open_view",
			TargetId:    formatRunViewID(repoSlug, run.ID),
			PayloadJson: `{"openSheet":true}`,
		})
	}

	var failedJobs []string
	for _, j := range jobs {
		if strings.EqualFold(strings.TrimSpace(j.Status), "completed") {
			conc := strings.ToLower(strings.TrimSpace(j.Conclusion))
			if conc != "success" && conc != "neutral" && conc != "skipped" {
				if len(failedJobs) < 12 && strings.TrimSpace(j.Name) != "" {
					failedJobs = append(failedJobs, fmt.Sprintf("%s (%s)", j.Name, firstNonEmpty(conc, j.Status)))
				}
			}
		}
	}
	var sduiTitle string
	var sduiNodes []*pluginv1.ViewNode
	if len(failedJobs) > 0 {
		sduiTitle = localizedPair(locale, fmt.Sprintf("失败任务 (%d)", len(failedJobs)), fmt.Sprintf("Failed Jobs (%d)", len(failedJobs)))
		items := make([]map[string]any, 0, len(failedJobs))
		for _, fn := range failedJobs {
			items = append(items, map[string]any{"title": fn, "tone": "destructive"})
		}
		propsBytes, _ := json.Marshal(map[string]any{"items": items})
		sduiNodes = []*pluginv1.ViewNode{
			{
				Id:        "failed-jobs-list",
				Kind:      "list",
				Tone:      "destructive",
				PropsJson: string(propsBytes),
			},
		}
	}

	subtitle := repoSlug
	if run != nil && strings.TrimSpace(run.HeadBranch) != "" {
		subtitle = fmt.Sprintf("%s · %s", repoSlug, strings.TrimSpace(run.HeadBranch))
	}
	return buildGitHubTimelineCard(
		title,
		subtitle,
		icon,
		tone,
		badges,
		nil,
		actions,
		sduiTitle,
		sduiNodes,
	)
}
