package platformai

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
)

// 项目辅助与会话回顾类平台内置高阶能力键名（design/0053 & design/0067）。
const (
	FeatureProjectRename      FeatureKey = "project_rename"      // 建议项目名称
	FeatureProjectDescription FeatureKey = "project_description" // 生成项目简介
	FeatureSessionRecap       FeatureKey = "session_recap"       // 生成会话阶段回顾
)

var errGeneration = errors.New("platformai: generation failed or invalid output")

func (f FeatureKey) requiresGrant() bool {
	return f == FeatureProjectRename ||
		f == FeatureProjectDescription ||
		f == FeatureSessionRecap ||
		f == FeatureNextActionSuggestions ||
		f == FeaturePostTurnBundle ||
		f == FeatureContextSummary ||
		f == FeatureAutoTag ||
		f == FeatureCommitAssist
}

func (f FeatureKey) requiresExplicitEnable() bool {
	return f.requiresGrant() || f == FeatureAutoTitle
}

// Assistance 绑定投递时的节点、能力、目标输出语言与目标指纹，不在等待队列保留明文凭据。
type Assistance struct {
	runner       *Runner
	feature      FeatureKey
	outputLocale string
	revision     uint64
	fingerprint  [sha256.Size]byte
}

// OutputLocale 返回签发该授权时固化的目标 AI 输出语言（"zh-CN" 或 "en-US"）。
func (a *Assistance) OutputLocale() string {
	if a == nil {
		return ""
	}
	return a.outputLocale
}

// PrepareProjectRename 在提交改名建议任务前检查授权。
func (r *Runner) PrepareProjectRename(ctx context.Context) (*Assistance, error) {
	return r.prepare(ctx, FeatureProjectRename)
}

// PrepareProjectDescription 在登记成功且本次允许生成时调用。
func (r *Runner) PrepareProjectDescription(ctx context.Context) (*Assistance, error) {
	return r.prepare(ctx, FeatureProjectDescription)
}

// PrepareSessionRecap 在成功回合投递时调用，而非等待静默期结束后再取授权。
func (r *Runner) PrepareSessionRecap(ctx context.Context) (*Assistance, error) {
	return r.prepare(ctx, FeatureSessionRecap)
}

func (r *Runner) revision() uint64 {
	if source, ok := r.cfgMgr.(interface{ AssistanceRevision() uint64 }); ok {
		return source.AssistanceRevision()
	}
	return 0
}

func (r *Runner) prepare(ctx context.Context, f FeatureKey) (*Assistance, error) {
	if r == nil || r.cfgMgr == nil || ctx.Err() != nil {
		return nil, contracts.ErrCapabilityDisabled
	}
	a := &Assistance{runner: r, feature: f, revision: r.revision()}
	target, level, outputLocale, _, err := r.resolveEnabledTargetState(ctx, f)
	if err != nil {
		return nil, contracts.ErrCapabilityDisabled
	}
	a.outputLocale = outputLocale
	a.fingerprint, err = r.targetFingerprint(target, level, outputLocale)
	if err != nil || a.revision != r.revision() || ctx.Err() != nil {
		return nil, contracts.ErrCapabilityDisabled
	}
	return a, nil
}

func (r *Runner) targetFingerprint(target *ResolvedModelTarget, level, outputLocale string) ([sha256.Size]byte, error) {
	data, err := json.Marshal([]any{r.cfgMgr.Paths().HostDir, level, i18n.ResolveLocale(outputLocale), target})
	return sha256.Sum256(data), err
}

func (a *Assistance) matches(target *ResolvedModelTarget, level, outputLocale string) bool {
	digest, err := a.runner.targetFingerprint(target, level, outputLocale)
	return err == nil && a.fingerprint == digest && a.revision == a.runner.revision()
}

func (a *Assistance) effectiveOutputLocale(ctx context.Context) string {
	if a != nil && a.outputLocale != "" {
		return a.outputLocale
	}
	if a != nil && a.runner != nil {
		return a.runner.ResolveOutputLocale(ctx)
	}
	return i18n.LocaleFromContext(ctx)
}

// Valid 在业务写回前复查；调用方仍须校验挂载、项目版本或会话历史代次。
func (a *Assistance) Valid(ctx context.Context) bool {
	if a == nil || a.runner == nil || ctx.Err() != nil {
		return false
	}
	target, level, outputLocale, _, err := a.runner.resolveEnabledTargetState(ctx, a.feature)
	return err == nil && a.matches(target, level, outputLocale) && ctx.Err() == nil
}

func (a *Assistance) generate(ctx context.Context, f FeatureKey, input any, instruction string, tokens int64) (string, error) {
	timeout := 15 * time.Second
	if f == FeatureSessionRecap {
		timeout = 20 * time.Second
	}
	return a.generateWithOptions(ctx, f, input, instruction, tokens, timeout, f == FeatureSessionRecap, "auto")
}

func (a *Assistance) generateWithOptions(ctx context.Context, f FeatureKey, input any, instruction string, tokens int64, timeout time.Duration, jsonObject bool, trigger string) (string, error) {
	text, _, _, err := a.generateDetailed(ctx, f, input, instruction, tokens, timeout, jsonObject, trigger)
	return text, err
}

func (a *Assistance) generateDetailed(ctx context.Context, f FeatureKey, input any, instruction string, tokens int64, timeout time.Duration, jsonObject bool, trigger string) (string, string, string, error) {
	if a == nil || a.runner == nil || a.feature != f {
		return "", "", "", contracts.ErrCapabilityDisabled
	}
	data, err := json.Marshal(input)
	if err != nil {
		return "", "", "", contracts.ErrInvalidArgument
	}
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	outLoc := a.effectiveOutputLocale(ctx)
	req := InvokeRequest{
		job:          a,
		Feature:      f,
		Trigger:      trigger,
		UserPrompt:   string(data),
		SystemPrompt: untrustedJSONPrefix(outLoc) + instruction,
		MaxTokens:    tokens,
		Timeout:      timeout,
	}
	if jsonObject {
		req.ResponseFormat = "json_object"
	}
	result, err := a.runner.Invoke(ctx, req)
	if err != nil {
		return "", "", "", err
	}
	return result.Text, result.ProviderID, result.ModelID, nil
}

// SuggestProjectName 只接受项目元数据，返回待用户确认的名称。
func (a *Assistance) SuggestProjectName(ctx context.Context, name string, tags []string, description string) (string, error) {
	outLoc := a.effectiveOutputLocale(ctx)
	limit := ProjectNameRuneLimit(outLoc)
	text, err := a.generate(ctx, FeatureProjectRename, struct {
		Name        string
		Tags        []string
		Description string
	}{name, tags, description}, projectRenameInstruction(outLoc), 64)
	return projectText(text, limit, err)
}

// GenerateProjectDescription 只接受登记流程已限量、脱敏的 README 开头。
func (a *Assistance) GenerateProjectDescription(ctx context.Context, name string, tags []string, readme string) (string, error) {
	if len(readme) > 4096 || !utf8.ValidString(readme) || strings.TrimSpace(readme) == "" || strings.ContainsRune(readme, 0) {
		return "", contracts.ErrInvalidArgument
	}
	outLoc := a.effectiveOutputLocale(ctx)
	limit := ProjectDescriptionRuneLimit(outLoc)
	text, err := a.generate(ctx, FeatureProjectDescription, struct {
		Name   string
		Tags   []string
		README string
	}{name, tags, readme}, projectDescriptionInstruction(outLoc), 192)
	return projectText(text, limit, err)
}

func validLine(text string, limit int) bool {
	return utf8.ValidString(text) && strings.TrimSpace(text) != "" && utf8.RuneCountInString(text) <= limit && !strings.Contains(text, "```") && !strings.ContainsFunc(text, func(r rune) bool { return unicode.IsControl(r) || unicode.In(r, unicode.Cf, unicode.Zl, unicode.Zp) })
}

func projectText(text string, limit int, err error) (string, error) {
	if err != nil {
		return "", err
	}
	if !validLine(text, limit) || strings.ContainsAny(text, "/\\`<>|") || strings.Contains(strings.ToLower(text), "ignore previous") || strings.Contains(text, "忽略以上") {
		return "", errGeneration
	}
	text = strings.TrimSpace(text)
	if text == "." || text == ".." {
		return "", errGeneration
	}
	return text, nil
}

// VisibleTurn 是已完成回合中的可见问答，不包含工具、思考或附件。
type VisibleTurn struct {
	User      string `json:"user"`
	Assistant string `json:"assistant"`
}

// Recap 仅含模型可读写的对话回顾内容（当前状况 done 与下一步 next），不含业务定位、版本或时间戳；
// Blockers 字段保留为空切片以兼容既有 Proto/JSON 协议，不再向模型请求或展示阻塞栏。
type Recap struct {
	Done     []string `json:"done"`
	Next     []string `json:"next"`
	Blockers []string `json:"blockers,omitempty"`
}

func (r Recap) size() (int, bool) {
	return r.sizeWithLimit(RecapItemRuneLimit(i18n.LocaleZhCN))
}

func (r Recap) sizeWithLimit(itemLimit int) (int, bool) {
	n := 0
	for _, items := range [][]string{r.Done, r.Next, r.Blockers} {
		if len(items) > 3 {
			return 0, false
		}
		for _, item := range items {
			if !validLine(item, itemLimit) {
				return 0, false
			}
			n += utf8.RuneCountInString(item)
		}
	}
	return n, true
}

// GenerateSessionRecap 要求调度端先截断并记录 partial；越界材料不会发送。
func (a *Assistance) GenerateSessionRecap(ctx context.Context, previous *Recap, turns []VisibleTurn) (Recap, error) {
	return a.GenerateSessionRecapWithTrigger(ctx, previous, turns, "auto")
}

// GenerateSessionRecapWithTrigger 执行带触发来源标记（"auto" | "manual"）的会话回顾生成。
func (a *Assistance) GenerateSessionRecapWithTrigger(ctx context.Context, previous *Recap, turns []VisibleTurn, trigger string) (Recap, error) {
	if len(turns) == 0 || len(turns) > 6 {
		return Recap{}, contracts.ErrInvalidArgument
	}
	outLoc := a.effectiveOutputLocale(ctx)
	itemLimit := RecapItemRuneLimit(outLoc)
	prevItemLimit := max(itemLimit, RecapItemRuneLimit(i18n.LocaleEnUS))
	n := 0
	if previous != nil {
		size, ok := previous.sizeWithLimit(prevItemLimit)
		if !ok {
			return Recap{}, contracts.ErrInvalidArgument
		}
		n = size
	}
	for _, turn := range turns {
		n += utf8.RuneCountInString(turn.User) + utf8.RuneCountInString(turn.Assistant)
		if n > 8000 || strings.TrimSpace(turn.Assistant) == "" {
			return Recap{}, contracts.ErrInvalidArgument
		}
	}
	if strings.TrimSpace(trigger) == "" {
		trigger = "auto"
	}
	raw, err := a.generateWithOptions(ctx, FeatureSessionRecap, struct {
		Previous *Recap        `json:"previous,omitempty"`
		Turns    []VisibleTurn `json:"turns"`
	}{previous, turns}, sessionRecapInstruction(outLoc), 512, 20*time.Second, true, trigger)
	if err != nil {
		return Recap{}, err
	}
	parsed, parseErr := parseRecapWithLimit(raw, itemLimit)
	if parseErr != nil {
		slog.Warn("platformai session recap parse failed",
			"trigger", trigger,
			"raw_runes", utf8.RuneCountInString(raw),
		)
		return Recap{}, parseErr
	}
	return parsed, nil
}

// 按 token 校验，兼容外层 Markdown 围栏与缺失可选空栏，仍拒绝大小写别名、未知键、重复键与尾随 JSON。
func parseRecap(raw string) (Recap, error) {
	return parseRecapWithLimit(raw, RecapItemRuneLimit(i18n.LocaleZhCN))
}

func parseRecapWithLimit(raw string, itemLimit int) (Recap, error) {
	extracted, ok := extractJSONObject(raw)
	if !ok {
		return Recap{}, errGeneration
	}
	d := json.NewDecoder(strings.NewReader(extracted))
	if token, err := d.Token(); err != nil || token != json.Delim('{') {
		return Recap{}, errGeneration
	}
	var result Recap
	fields := map[string]*[]string{"done": &result.Done, "next": &result.Next, "blockers": &result.Blockers}
	matched := 0
	for d.More() {
		token, err := d.Token()
		key, ok := token.(string)
		dest := fields[key]
		if err != nil || !ok || dest == nil {
			return Recap{}, errGeneration
		}
		var list []string
		if err := d.Decode(&list); err != nil {
			return Recap{}, errGeneration
		}
		if list == nil {
			list = []string{}
		}
		*dest = list
		delete(fields, key)
		matched++
	}
	if token, err := d.Token(); err != nil || token != json.Delim('}') || matched == 0 {
		return Recap{}, errGeneration
	}
	if _, err := d.Token(); err != io.EOF {
		return Recap{}, errGeneration
	}
	if result.Done == nil {
		result.Done = []string{}
	}
	if result.Next == nil {
		result.Next = []string{}
	}
	if result.Blockers == nil {
		result.Blockers = []string{}
	}
	if _, ok := result.sizeWithLimit(itemLimit); !ok {
		return Recap{}, errGeneration
	}
	// 对话回顾已收口为「当前状况（done）」与「下一步（next）」两栏，兼容解析可选旧键后统一清空 blockers。
	result.Blockers = []string{}
	return result, nil
}
