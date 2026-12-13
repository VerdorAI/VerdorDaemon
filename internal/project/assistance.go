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
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
)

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
}

// SetRepoAssistance 在启动阶段、开放 RPC 前注入 Bamboo 项目能力和守护进程生命周期。
func (m *Manager) SetRepoAssistance(ctx context.Context, runner *platformai.Runner, publish func(string, bool)) {
	if runner == nil || ctx == nil {
		m.assistance = nil
		return
	}
	m.assistance = &repoAssistance{
		lifetime: ctx, publish: publish,
		rename:   func(c context.Context) (repoJob, error) { return runner.PrepareProjectRename(c) },
		describe: func(c context.Context) (repoJob, error) { return runner.PrepareProjectDescription(c) },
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
	return strings.TrimSpace(text) == "" || validManualRepoText(text, 160)
}

var errRepoAssistanceDisabled = fmt.Errorf("%w: project assistance unavailable", contracts.ErrPreconditionFailed)

// SuggestRepoName 只将已登记的展示元数据交给无工具模型；建议绑定读取时的版本。
func (m *Manager) SuggestRepoName(ctx context.Context, id string) (string, uint64, error) {
	if strings.TrimSpace(id) == "" {
		return "", 0, contracts.ErrInvalidArgument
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
	name, err := job.SuggestProjectName(ctx, rec.DisplayName, rec.Tags, rec.Description)
	if ctx.Err() != nil {
		return "", 0, ctx.Err()
	}
	if err != nil || !validRepoText(name, 48) || !job.Valid(ctx) {
		return "", 0, fmt.Errorf("%w: name suggestion unavailable", contracts.ErrPreconditionFailed)
	}
	return strings.TrimSpace(name), rec.Revision, nil
}

// ApplyRepoName 按用户确认版本应用可编辑名称，不再次调用模型。
func (m *Manager) ApplyRepoName(ctx context.Context, id string, revision uint64, name string) (*contracts.RegisteredRepoRecord, error) {
	id = strings.TrimSpace(id)
	if id == "" || revision == 0 || revision > math.MaxInt64 || !validRepoText(name, 48) {
		return nil, contracts.ErrInvalidArgument
	}
	store, ok := m.store.(contracts.RepoAssistanceStore)
	if !ok || m.assistance == nil {
		return nil, errRepoAssistanceDisabled
	}
	job, err := m.assistance.rename(ctx)
	if err != nil || !job.Valid(ctx) {
		return nil, errRepoAssistanceDisabled
	}
	return store.RenameRegisteredRepo(ctx, id, revision, strings.TrimSpace(name), m.now().UnixMilli())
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
	go func() {
		run, cancel := context.WithTimeout(a.lifetime, 10*time.Second)
		defer cancel()
		updated := m.generateDescription(run, store, job, rec)
		if a.publish != nil {
			a.publish(rec.RepoID, updated)
		}
	}()
	return true
}

func (m *Manager) generateDescription(ctx context.Context, store contracts.RepoAssistanceStore, job repoJob, rec contracts.RegisteredRepoRecord) bool {
	if !job.Valid(ctx) {
		return false
	}
	readme := repoReadme(rec.OriginRootPath)
	if readme == "" {
		return false
	}
	current, err := m.store.GetRegisteredRepo(ctx, rec.RepoID)
	if err != nil || current.Revision != rec.Revision || current.Description != "" || !job.Valid(ctx) {
		return false
	}
	text, err := job.GenerateProjectDescription(ctx, rec.DisplayName, rec.Tags, readme)
	if err != nil || !validRepoText(text, 160) || !job.Valid(ctx) {
		return false
	}
	updated, err := store.FillRepoDescription(ctx, rec.RepoID, rec.Revision, strings.TrimSpace(text), m.now().UnixMilli())
	return err == nil && updated
}
