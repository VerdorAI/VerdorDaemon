package project

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
)

// ==============================
// 导出项目命名与简介辅助能力接口
// ==============================

// 编译期契约一致性断言。
var (
	_ contracts.RepoNaming               = (*Manager)(nil)
	_ contracts.RepoDescriptionSuggester = (*Manager)(nil)
)

// SetRepoAssistance 在启动阶段、开放 RPC 前注入平台高阶项目能力执行器与守护进程生命周期。
// 当 runner 或 ctx 为 nil 时禁用项目命名与简介辅助能力。
func (m *Manager) SetRepoAssistance(ctx context.Context, runner *platformai.Runner, publish func(string, bool)) {
	if runner == nil || ctx == nil {
		m.assistance = nil
		return
	}
	m.assistance = &repoAssistance{
		lifetime: ctx,
		publish:  publish,
		rename:   func(c context.Context) (repoJob, error) { return runner.PrepareProjectRename(c) },
		describe: func(c context.Context) (repoJob, error) { return runner.PrepareProjectDescription(c) },
		record:   runner.RecordActivity,
	}
}

// SuggestRepoName 只将已登记的展示元数据交给无工具模型生成候选展示名，返回候选名与读取时的版本，不直接写库（design/0053）。
func (m *Manager) SuggestRepoName(ctx context.Context, id string) (string, uint64, error) {
	if strings.TrimSpace(id) == "" {
		return "", 0, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			"repo_id is required",
			nil,
		).WithViolations(contracts.NewFieldViolation("repo_id", contracts.ReasonInvalidArgument, nil))
	}
	if m.assistance == nil {
		return "", 0, errRepoAssistanceDisabled
	}
	rec, err := m.store.GetRegisteredRepo(ctx, id)
	if err != nil {
		return "", 0, err
	}
	job, err := m.assistance.rename(ctx)
	if err != nil || !job.Valid(ctx) {
		return "", 0, errRepoAssistanceDisabled
	}
	outputLocale := resolveRepoOutputLocale(ctx, job)
	name, err := job.SuggestProjectName(ctx, rec.DisplayName, rec.Tags, rec.Description)
	if ctx.Err() != nil {
		return "", 0, ctx.Err()
	}
	if err != nil || !validRepoText(name, platformai.ProjectNameRuneLimit(outputLocale)) || !job.Valid(ctx) {
		return "", 0, fmt.Errorf("%w: name suggestion unavailable", contracts.ErrPreconditionFailed)
	}
	return strings.TrimSpace(name), rec.Revision, nil
}

// SuggestRepoDescription 按需读取已登记项目的脱敏 README 或根目录清单元数据并生成单行用途简介建议。
//
// 该方法严格只读，不直接写库，仅返回候选简介（不超过 160 字）与读取时的仓库版本供前端确认后保存；
// 若未开启能力、未找到可用 README/清单元数据或模型输出不合规，返回包装了 [contracts.ErrPreconditionFailed]
// 的错误，并在无可用材料时向调用台账记录脱敏跳过状态（design/0067 §3.7）。
func (m *Manager) SuggestRepoDescription(ctx context.Context, id string) (string, uint64, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return "", 0, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			"repo_id is required",
			nil,
		).WithViolations(contracts.NewFieldViolation("repo_id", contracts.ReasonInvalidArgument, nil))
	}
	a := m.assistance
	if a == nil {
		return "", 0, errRepoAssistanceDisabled
	}
	rec, err := m.store.GetRegisteredRepo(ctx, id)
	if err != nil {
		return "", 0, err
	}
	job, err := a.describe(ctx)
	if err != nil || !job.Valid(ctx) {
		return "", 0, errRepoAssistanceDisabled
	}
	uiLocale := i18n.LocaleFromContext(ctx)
	outputLocale := resolveRepoOutputLocale(ctx, job)
	readme := repoReadme(rec.OriginRootPath)
	if readme == "" {
		a.recordActivity(platformai.ActivityRecord{
			Feature:   platformai.FeatureProjectDescription,
			Status:    "skipped",
			Trigger:   "manual",
			ErrorCode: "material_empty",
			Message:   repoMaterialEmptyActivityMessage(uiLocale),
		})
		return "", 0, fmt.Errorf("%w: %s", contracts.ErrPreconditionFailed, repoMaterialEmptyErrorMessage(uiLocale))
	}
	runCtx, cancel := context.WithTimeout(ctx, repoDescriptionTimeout)
	defer cancel()
	text, err := job.GenerateProjectDescription(runCtx, rec.DisplayName, rec.Tags, readme)
	if ctx.Err() != nil {
		return "", 0, ctx.Err()
	}
	if err != nil || !validRepoText(text, platformai.ProjectDescriptionRuneLimit(outputLocale)) || !job.Valid(ctx) {
		return "", 0, fmt.Errorf("%w: description suggestion unavailable", contracts.ErrPreconditionFailed)
	}
	return strings.TrimSpace(text), rec.Revision, nil
}

// ApplyRepoName 按用户确认版本应用可编辑展示名称，不再次调用模型（design/0053）。
func (m *Manager) ApplyRepoName(ctx context.Context, id string, revision uint64, name string) (*contracts.RegisteredRepoRecord, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return nil, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			"repo_id is required",
			nil,
		).WithViolations(contracts.NewFieldViolation("repo_id", contracts.ReasonInvalidArgument, nil))
	}
	if strings.TrimSpace(name) == "" {
		return nil, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonProjectDisplayNameRequired,
			"display_name is required",
			nil,
		).WithViolations(contracts.NewFieldViolation("display_name", contracts.ReasonProjectDisplayNameRequired, nil))
	}
	if revision == 0 || revision > math.MaxInt64 || !validRepoText(name, repoNameLimitForText(name)) {
		return nil, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			"invalid display_name or revision",
			nil,
		).WithViolations(contracts.NewFieldViolation("display_name", contracts.ReasonInvalidArgument, nil))
	}
	store, ok := m.store.(contracts.RepoAssistanceStore)
	if !ok || m.assistance == nil {
		return nil, errRepoAssistanceDisabled
	}
	job, err := m.assistance.rename(ctx)
	if err != nil || !job.Valid(ctx) {
		return nil, errRepoAssistanceDisabled
	}
	rec, err := store.RenameRegisteredRepo(ctx, id, revision, strings.TrimSpace(name), m.now().UnixMilli())
	if err != nil {
		return nil, err
	}
	if rec != nil {
		rec.IconDataURL = readCachedRepoIconDataURL(m.repoIconCacheDir(), rec.RepoID)
	}
	return rec, nil
}

// ==============================
// 私有异步简介回填与校验辅助
// ==============================

// repoDescriptionTimeout 定义后台自动生成与按需建议项目简介的超时上限（design/0067 §3.7）。
const repoDescriptionTimeout = 20 * time.Second

// 每个任务独立持有投递时授权，不缓存 Runner 的调用结果或明文凭据。
type repoJob interface {
	Valid(context.Context) bool
	SuggestProjectName(context.Context, string, []string, string) (string, error)
	GenerateProjectDescription(context.Context, string, []string, string) (string, error)
}

type repoAssistance struct {
	lifetime         context.Context
	rename, describe func(context.Context) (repoJob, error)
	publish          func(string, bool)
	record           func(platformai.ActivityRecord)
}

func (a *repoAssistance) recordActivity(rec platformai.ActivityRecord) {
	if a != nil && a.record != nil {
		a.record(rec)
	}
}

func validRepoText(text string, limit int) bool {
	clean := strings.TrimSpace(text)
	if clean == "" || clean == "." || clean == ".." || !utf8.ValidString(text) || utf8.RuneCountInString(clean) > limit || strings.ContainsAny(text, "/\\`<>|") {
		return false
	}
	if strings.Contains(strings.ToLower(text), "ignore previous") || strings.Contains(text, "忽略以上") {
		return false
	}
	return !strings.ContainsFunc(text, func(r rune) bool { return unicode.IsControl(r) || unicode.In(r, unicode.Cf, unicode.Zl, unicode.Zp) })
}

// validManualRepoText 兼容旧表单的「前端 / 后端」分隔符，仍拒绝路径和多行输入。
func validManualRepoText(text string, limit int) bool {
	return validRepoText(strings.ReplaceAll(text, " / ", " · "), limit)
}

func validRepoDescription(text string) bool {
	return strings.TrimSpace(text) == "" || validManualRepoText(text, repoDescriptionLimitForText(text))
}

func containsHan(text string) bool {
	for _, r := range text {
		if unicode.Is(unicode.Han, r) {
			return true
		}
	}
	return false
}

func repoNameLimitForText(text string) int {
	if containsHan(text) {
		return platformai.ProjectNameRuneLimit(i18n.LocaleZhCN)
	}
	return platformai.ProjectNameRuneLimit(i18n.LocaleEnUS)
}

func repoDescriptionLimitForText(text string) int {
	if containsHan(text) {
		return platformai.ProjectDescriptionRuneLimit(i18n.LocaleZhCN)
	}
	return platformai.ProjectDescriptionRuneLimit(i18n.LocaleEnUS)
}

func resolveRepoOutputLocale(ctx context.Context, job repoJob) string {
	if job != nil {
		if provider, ok := job.(interface{ OutputLocale() string }); ok {
			if loc := strings.TrimSpace(provider.OutputLocale()); loc != "" {
				return i18n.ResolveLocale(loc)
			}
		}
	}
	return i18n.LocaleFromContext(ctx)
}

func repoMaterialEmptyActivityMessage(locale string) string {
	if i18n.ResolveLocale(locale) == i18n.LocaleZhCN {
		return "未找到可用于总结的 README 或项目说明"
	}
	return "No README or project manifest found to summarize"
}

func repoMaterialEmptyErrorMessage(locale string) string {
	if i18n.ResolveLocale(locale) == i18n.LocaleZhCN {
		return "未找到可用于总结的 README 或项目说明，请手动填写"
	}
	return "No README or project manifest found to summarize; please enter a description manually"
}

var errRepoAssistanceDisabled = contracts.NewCodedError(
	contracts.ErrPreconditionFailed,
	contracts.ReasonConfigCapabilityDisabled,
	"project assistance unavailable",
	nil,
)

type repoDescriptionTask struct {
	rec          contracts.RegisteredRepoRecord
	job          repoJob
	outputLocale string
	uiLocale     string
}

func (m *Manager) startDescription(ctx context.Context, rec contracts.RegisteredRepoRecord) bool {
	a := m.assistance
	store, ok := m.store.(contracts.RepoAssistanceStore)
	if a == nil || !ok || a.lifetime.Err() != nil {
		return false
	}
	job, err := a.describe(ctx)
	if err != nil || !job.Valid(ctx) {
		return false
	}
	rec.Tags = append([]string(nil), rec.Tags...)
	// 固化入站 RPC 的目标输出语言与界面语言，避免脱离 RPC 改从 a.lifetime 派生后丢失 x-verdor-locale（design/0080）。
	task := repoDescriptionTask{
		rec:          rec,
		job:          job,
		outputLocale: resolveRepoOutputLocale(ctx, job),
		uiLocale:     i18n.LocaleFromContext(ctx),
	}
	go func(t repoDescriptionTask) {
		bgCtx := i18n.WithLocale(a.lifetime, t.outputLocale)
		run, cancel := context.WithTimeout(bgCtx, repoDescriptionTimeout)
		defer cancel()
		updated := m.generateDescription(run, a, store, t)
		if a.publish != nil {
			a.publish(t.rec.RepoID, updated)
		}
	}(task)
	return true
}

func (m *Manager) generateDescription(ctx context.Context, a *repoAssistance, store contracts.RepoAssistanceStore, task repoDescriptionTask) bool {
	job := task.job
	rec := task.rec
	if !job.Valid(ctx) {
		return false
	}
	readme := repoReadme(rec.OriginRootPath)
	if readme == "" {
		a.recordActivity(platformai.ActivityRecord{
			Feature:   platformai.FeatureProjectDescription,
			Status:    "skipped",
			Trigger:   "auto",
			ErrorCode: "material_empty",
			Message:   repoMaterialEmptyActivityMessage(task.uiLocale),
		})
		return false
	}
	current, err := m.store.GetRegisteredRepo(ctx, rec.RepoID)
	if err != nil || current.Revision != rec.Revision || current.Description != "" || !job.Valid(ctx) {
		return false
	}
	text, err := job.GenerateProjectDescription(ctx, rec.DisplayName, rec.Tags, readme)
	if err != nil || !validRepoText(text, platformai.ProjectDescriptionRuneLimit(task.outputLocale)) || !job.Valid(ctx) {
		return false
	}
	updated, err := store.FillRepoDescription(ctx, rec.RepoID, rec.Revision, strings.TrimSpace(text), m.now().UnixMilli())
	return err == nil && updated
}
