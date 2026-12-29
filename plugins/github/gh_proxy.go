package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 免宿主机 gh 依赖的统一纯 Go 代理执行引擎（BUG 0193）
// ==============================

const (
	ghProxyToolName     = "gh"
	ghProxyMaxAPIBytes  = 256 * 1024
	ghProxyDefaultLimit = 20
	ghProxyMaxLimit     = 50
)

type ghProxyInput struct {
	Command string   `json:"command"`
	Args    []string `json:"args"`
	Owner   string   `json:"owner"`
	Repo    string   `json:"repo"`
}

type parsedGHCommand struct {
	Tokens []string
	Owner  string
	Repo   string
}

type ghCommitStatusResp struct {
	State    string `json:"state"`
	Statuses []struct {
		Context     string `json:"context"`
		State       string `json:"state"`
		Description string `json:"description"`
		TargetURL   string `json:"target_url"`
	} `json:"statuses"`
}

// ToolRequiresApproval 实现 [pluginsdk.ToolApprovalEvaluator]：
// 对统一 `gh` 代理工具按解析后的子命令与 HTTP 语义动态判定是否属于写操作（只读免批、写操作经宿主审批且兼容 YOLO 自动放行）。
func (p *Plugin) ToolRequiresApproval(toolName, inputJSON string) bool {
	if strings.TrimSpace(toolName) != ghProxyToolName {
		return false
	}
	return IsGHProxyCommandWrite(inputJSON)
}

// IsGHProxyCommandWrite 判定一次 `gh` 代理工具调用是否属于写操作（Fail-Closed：未明确识别为只读则视为写操作）。
// 若入参为空或语法错误返回 false，交由工具直接返回参数提示而不弹无意义审批框。
func IsGHProxyCommandWrite(inputJSON string) bool {
	parsed, err := parseGHProxyInvocation(inputJSON)
	if err != nil || len(parsed.Tokens) == 0 {
		return false
	}
	return isGHCommandTokensWrite(parsed.Tokens)
}

func isGHCommandTokensWrite(tokens []string) bool {
	if len(tokens) == 0 {
		return false
	}
	cmd := strings.ToLower(strings.TrimSpace(tokens[0]))
	sub := ""
	if len(tokens) > 1 {
		for _, tok := range tokens[1:] {
			if !strings.HasPrefix(tok, "-") {
				sub = strings.ToLower(strings.TrimSpace(tok))
				break
			}
		}
	}

	switch cmd {
	case "check", "checks", "status":
		return false
	case "auth":
		return sub != "" && sub != "status"
	case "pr":
		switch sub {
		case "", "view", "list", "ls", "diff", "checks", "check", "files", "status":
			return false
		default:
			return true
		}
	case "issue":
		switch sub {
		case "view", "list", "ls", "status":
			return false
		default:
			return true
		}
	case "run":
		switch sub {
		case "list", "ls", "view":
			return false
		default:
			return true
		}
	case "workflow":
		switch sub {
		case "list", "ls", "view":
			return false
		default:
			return true
		}
	case "release":
		switch sub {
		case "list", "ls", "view":
			return false
		default:
			return true
		}
	case "repo":
		switch sub {
		case "view":
			return false
		default:
			return true
		}
	case "commit", "commits":
		switch sub {
		case "", "list", "ls", "view", "show":
			return false
		default:
			if looksLikeCommitRef(sub) {
				return false
			}
			return true
		}
	case "search":
		switch sub {
		case "prs", "issues", "repos", "commits", "code":
			return false
		default:
			return true
		}
	case "api":
		return isGHAPICommandWrite(tokens[1:])
	default:
		// 未知顶层子命令默认走保守拦截（工具层也会返回支持清单错误）。
		return true
	}
}

func looksLikeCommitRef(tok string) bool {
	s := strings.TrimSpace(tok)
	if strings.EqualFold(s, "HEAD") {
		return true
	}
	if len(s) < 7 || len(s) > 40 {
		return false
	}
	for _, r := range s {
		if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'f') || (r >= 'A' && r <= 'F')) {
			return false
		}
	}
	return true
}

type parsedGHAPIRequest struct {
	Endpoint       string
	Method         string
	Headers        map[string]string
	Fields         map[string]any
	IsGraphQL      bool
	GraphQLQuery   string
	HasInputFlag   bool
	HasWriteField  bool
	SawWriteMethod bool
	SawWriteQuery  bool
}

// parseGHAPIRequest 是 `gh api` 审批分类器与执行器唯一共享的权威参数解析器，
// 彻底杜绝紧凑短参、悬空长参、选项优先级倒置与大小写覆写等 Parser Differential 审批逃逸（BUG 0193 P0-2）。
func parseGHAPIRequest(args []string) (parsedGHAPIRequest, error) {
	req := parsedGHAPIRequest{
		Headers: make(map[string]string),
		Fields:  make(map[string]any),
	}
	var pos []string
	var explicitMethod string
	hasAnyField := false

	recordMethod := func(raw string) {
		m := strings.ToUpper(strings.TrimSpace(raw))
		explicitMethod = m
		if m != "" && m != http.MethodGet && m != http.MethodHead {
			req.SawWriteMethod = true
		}
	}
	applyField := func(raw string, typed bool) {
		hasAnyField = true
		k, v, ok := strings.Cut(raw, "=")
		key := strings.TrimSpace(k)
		if !ok || key == "" {
			return
		}
		if strings.EqualFold(key, "query") && isGraphQLQueryMutation(v) {
			req.SawWriteQuery = true
		}
		if typed {
			req.Fields[key] = parseTypedGHField(v)
		} else {
			req.Fields[key] = v
		}
	}
	applyHeader := func(raw string) error {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" || strings.HasPrefix(trimmed, "-") || !strings.Contains(trimmed, ":") {
			return fmt.Errorf("invalid header value %q (expected 'Key: Value')", raw)
		}
		if k, v, ok := strings.Cut(trimmed, ":"); ok && strings.TrimSpace(k) != "" {
			req.Headers[strings.TrimSpace(k)] = strings.TrimSpace(v)
			return nil
		}
		return fmt.Errorf("invalid header value %q (expected 'Key: Value')", raw)
	}

	for i := 0; i < len(args); i++ {
		tok := args[i]
		if tok == "--" {
			pos = append(pos, args[i+1:]...)
			break
		}
		if !strings.HasPrefix(tok, "-") || tok == "-" {
			pos = append(pos, tok)
			continue
		}
		switch {
		case tok == "-X" || tok == "--method":
			if i+1 >= len(args) {
				return req, fmt.Errorf("missing value for %s", tok)
			}
			i++
			recordMethod(args[i])
		case strings.HasPrefix(tok, "--method="):
			recordMethod(strings.TrimPrefix(tok, "--method="))
		case strings.HasPrefix(tok, "-X") && len(tok) > 2:
			recordMethod(strings.TrimPrefix(strings.TrimPrefix(tok, "-X"), "="))

		case tok == "-f" || tok == "--raw-field":
			if i+1 >= len(args) {
				return req, fmt.Errorf("missing value for %s", tok)
			}
			i++
			applyField(args[i], false)
		case strings.HasPrefix(tok, "--raw-field="):
			applyField(strings.TrimPrefix(tok, "--raw-field="), false)
		case strings.HasPrefix(tok, "-f") && len(tok) > 2:
			applyField(strings.TrimPrefix(tok[2:], "="), false)

		case tok == "-F" || tok == "--field":
			if i+1 >= len(args) {
				return req, fmt.Errorf("missing value for %s", tok)
			}
			i++
			applyField(args[i], true)
		case strings.HasPrefix(tok, "--field="):
			applyField(strings.TrimPrefix(tok, "--field="), true)
		case strings.HasPrefix(tok, "-F") && len(tok) > 2:
			applyField(strings.TrimPrefix(tok[2:], "="), true)

		case tok == "-H" || tok == "--header":
			if i+1 >= len(args) {
				return req, fmt.Errorf("missing value for %s", tok)
			}
			i++
			if err := applyHeader(args[i]); err != nil {
				return req, err
			}
		case strings.HasPrefix(tok, "--header="):
			if err := applyHeader(strings.TrimPrefix(tok, "--header=")); err != nil {
				return req, err
			}
		case strings.HasPrefix(tok, "-H") && len(tok) > 2:
			if err := applyHeader(strings.TrimPrefix(tok[2:], "=")); err != nil {
				return req, err
			}

		case tok == "--input":
			req.HasInputFlag = true
			if i+1 >= len(args) {
				return req, fmt.Errorf("missing value for %s", tok)
			}
			i++
		case strings.HasPrefix(tok, "--input="):
			req.HasInputFlag = true

		default:
			// 其他未知长参数（如 --jq / --paginate / --silent / --cache）：不吞下一个带 '-' 的标志以防参数走私。
			if strings.HasPrefix(tok, "--") && !strings.Contains(tok, "=") {
				if i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
					// 仅当下一个参数不是位置参数候选（例如已有 endpoint）或明确为 --jq/--template/--cache 时才消费
					flagName := strings.TrimPrefix(tok, "--")
					if flagName == "jq" || flagName == "template" || flagName == "cache" || flagName == "hostname" || flagName == "preview" {
						i++
					}
				}
			} else if len(tok) == 2 && (tok == "-q" || tok == "-t" || tok == "-p") && i+1 < len(args) {
				i++
			}
		}
	}

	if len(pos) > 0 {
		req.Endpoint = strings.TrimSpace(pos[0])
	}
	req.IsGraphQL = isGraphQLEndpoint(req.Endpoint)
	req.HasWriteField = hasAnyField || req.HasInputFlag

	if explicitMethod != "" {
		req.Method = explicitMethod
	} else if req.IsGraphQL || hasAnyField || req.HasInputFlag {
		req.Method = http.MethodPost
	} else {
		req.Method = http.MethodGet
	}

	if qVal, ok := req.Fields["query"]; ok {
		if qStr, okStr := qVal.(string); okStr {
			req.GraphQLQuery = qStr
		}
	}
	return req, nil
}

func isGraphQLEndpoint(endpoint string) bool {
	trimmed := strings.TrimSpace(endpoint)
	if trimmed == "" {
		return false
	}
	pathPart := trimmed
	if strings.Contains(strings.ToLower(trimmed), "://") || strings.HasPrefix(trimmed, "//") {
		if u, err := url.Parse(trimmed); err == nil {
			pathPart = u.Path
		}
	} else if idx := strings.IndexAny(trimmed, "?#"); idx >= 0 {
		pathPart = trimmed[:idx]
	}
	clean := strings.ToLower(strings.Trim(pathPart, "/"))
	return clean == "graphql" || clean == "api/graphql"
}

func isGHAPICommandWrite(args []string) bool {
	parsed, err := parseGHAPIRequest(args)
	if err != nil {
		// 畸形/走私 api 标志一律 Fail-Closed 拦截（且执行器亦会直接拒绝执行零发包）。
		return true
	}
	if parsed.HasInputFlag {
		return true
	}
	if parsed.IsGraphQL {
		if parsed.Method != http.MethodPost || parsed.SawWriteQuery {
			return true
		}
		return isGraphQLQueryMutation(parsed.GraphQLQuery)
	}
	if parsed.SawWriteMethod || (parsed.Method != http.MethodGet && parsed.Method != http.MethodHead) {
		return true
	}
	return false
}

// isGraphQLQueryMutation 以词法扫描检查 GraphQL 文档的全部顶层定义（剥离 # 注释与单/三引号字符串）：
// 仅当文档恰好包含 1 个顶层只读操作（匿名 `{ ... }` 或 `query ...`）且零 `mutation`/`subscription` 时返回 false，
// 其余任何多操作文档、未知关键字、未闭合引号或空文档一律 Fail-Closed 视为写操作（BUG 0193 P0-2）。
func isGraphQLQueryMutation(raw string) bool {
	src := strings.TrimSpace(raw)
	if src == "" {
		return true
	}
	var (
		depth        int
		parenDepth   int
		topOpCount   int
		expectOpHead = true
		sawFragment  bool
	)
	i := 0
	for i < len(src) {
		ch := src[i]
		// 空白与 GraphQL 忽略字符（逗号）
		if ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n' || ch == ',' {
			i++
			continue
		}
		// 跳过 # 行注释
		if ch == '#' {
			for i < len(src) && src[i] != '\n' {
				i++
			}
			continue
		}
		// 跳过 """ 块字符串与 " 普通字符串
		if ch == '"' {
			if i+2 < len(src) && src[i+1] == '"' && src[i+2] == '"' {
				i += 3
				closed := false
				for i < len(src) {
					if src[i] == '\\' && i+3 < len(src) && src[i+1] == '"' && src[i+2] == '"' && src[i+3] == '"' {
						i += 4
						continue
					}
					if i+2 < len(src) && src[i] == '"' && src[i+1] == '"' && src[i+2] == '"' {
						i += 3
						closed = true
						break
					}
					i++
				}
				if !closed {
					return true
				}
				continue
			}
			i++
			closed := false
			for i < len(src) {
				if src[i] == '\\' && i+1 < len(src) {
					i += 2
					continue
				}
				if src[i] == '"' {
					i++
					closed = true
					break
				}
				if src[i] == '\n' || src[i] == '\r' {
					return true
				}
				i++
			}
			if !closed {
				return true
			}
			continue
		}
		switch ch {
		case '(':
			parenDepth++
			i++
			continue
		case ')':
			if parenDepth > 0 {
				parenDepth--
			}
			i++
			continue
		case '{':
			if depth == 0 && parenDepth == 0 {
				if expectOpHead {
					// 匿名只读简写 `{ viewer { login } }`
					topOpCount++
					expectOpHead = false
				}
			}
			depth++
			i++
			continue
		case '}':
			if depth <= 0 {
				return true
			}
			depth--
			if depth == 0 && parenDepth == 0 {
				expectOpHead = true
				sawFragment = false
			}
			i++
			continue
		}

		// 扫描标识符
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_' {
			start := i
			i++
			for i < len(src) && ((src[i] >= 'a' && src[i] <= 'z') || (src[i] >= 'A' && src[i] <= 'Z') || (src[i] >= '0' && src[i] <= '9') || src[i] == '_') {
				i++
			}
			if depth == 0 && parenDepth == 0 && expectOpHead {
				word := strings.ToLower(src[start:i])
				switch word {
				case "query":
					topOpCount++
					expectOpHead = false
				case "fragment":
					sawFragment = true
					expectOpHead = false
				case "mutation", "subscription":
					return true
				default:
					if !sawFragment {
						return true
					}
				}
			}
			continue
		}
		i++
	}
	if depth != 0 || parenDepth != 0 {
		return true
	}
	return topOpCount != 1
}

// ==============================
// 入参分词、全局标志剥离与主调度入口
// ==============================

func parseGHProxyInvocation(inputJSON string) (parsedGHCommand, error) {
	var in ghProxyInput
	if strings.TrimSpace(inputJSON) != "" {
		if err := json.Unmarshal([]byte(inputJSON), &in); err != nil {
			return parsedGHCommand{}, fmt.Errorf("invalid gh tool arguments: %w", err)
		}
	}

	var rawTokens []string
	if len(in.Args) > 0 {
		rawTokens = append(rawTokens, in.Args...)
	} else if strings.TrimSpace(in.Command) != "" {
		toks, err := splitGHCommandArgs(in.Command)
		if err != nil {
			return parsedGHCommand{}, err
		}
		rawTokens = toks
	}

	// 兼容自动剥离误带的前导 `gh`（允许直接传 `check ...`，也兼容 `gh check ...` 或多重 `gh gh ...`）。
	for len(rawTokens) > 0 && strings.EqualFold(strings.TrimSpace(rawTokens[0]), "gh") {
		rawTokens = rawTokens[1:]
	}

	owner := strings.TrimSpace(in.Owner)
	repo := strings.TrimSpace(in.Repo)
	if owner == "" && strings.Contains(repo, "/") {
		o, r, ok := splitRepoSlug(repo)
		if !ok {
			return parsedGHCommand{}, fmt.Errorf("invalid repository format %q (expected owner/repo)", repo)
		}
		owner, repo = o, r
	} else if owner != "" || repo != "" {
		if (owner != "" && !ghOwnerRepoRe.MatchString(owner)) || (repo != "" && !ghOwnerRepoRe.MatchString(repo)) {
			return parsedGHCommand{}, fmt.Errorf("invalid repository owner/repo %q/%q", owner, repo)
		}
	}

	// 剥离全局 `-R` / `--repo` 仓库覆写参数；若显式传入但缺值或格式非法立即报错，绝不静默回退当前工作区仓库（BUG 0193 P1-4）。
	filtered := make([]string, 0, len(rawTokens))
	for i := 0; i < len(rawTokens); i++ {
		tok := rawTokens[i]
		if tok == "--" {
			filtered = append(filtered, rawTokens[i:]...)
			break
		}
		switch {
		case tok == "-R" || tok == "--repo":
			if i+1 >= len(rawTokens) {
				return parsedGHCommand{}, fmt.Errorf("missing repository value after %s (expected owner/repo)", tok)
			}
			i++
			o, r, ok := splitRepoSlug(rawTokens[i])
			if !ok {
				return parsedGHCommand{}, fmt.Errorf("invalid repository %q after %s (expected owner/repo)", rawTokens[i], tok)
			}
			owner, repo = o, r
		case strings.HasPrefix(tok, "--repo="):
			rawSlug := strings.TrimPrefix(tok, "--repo=")
			o, r, ok := splitRepoSlug(rawSlug)
			if !ok {
				return parsedGHCommand{}, fmt.Errorf("invalid repository %q (expected owner/repo)", rawSlug)
			}
			owner, repo = o, r
		case strings.HasPrefix(tok, "-R") && len(tok) > 2:
			rawSlug := strings.TrimPrefix(strings.TrimPrefix(tok, "-R"), "=")
			o, r, ok := splitRepoSlug(rawSlug)
			if !ok {
				return parsedGHCommand{}, fmt.Errorf("invalid repository %q (expected owner/repo)", rawSlug)
			}
			owner, repo = o, r
		default:
			filtered = append(filtered, tok)
		}
	}

	return parsedGHCommand{
		Tokens: filtered,
		Owner:  owner,
		Repo:   repo,
	}, nil
}

func splitGHCommandArgs(raw string) ([]string, error) {
	var (
		out      []string
		cur      strings.Builder
		inSingle bool
		inDouble bool
		escaped  bool
		hasToken bool
	)
	for _, r := range raw {
		switch {
		case escaped:
			cur.WriteRune(r)
			escaped = false
			hasToken = true
		case r == '\\' && !inSingle:
			escaped = true
			hasToken = true
		case r == '\'' && !inDouble:
			inSingle = !inSingle
			hasToken = true
		case r == '"' && !inSingle:
			inDouble = !inDouble
			hasToken = true
		case !inSingle && !inDouble && (r == ' ' || r == '\t' || r == '\n' || r == '\r'):
			if hasToken {
				out = append(out, cur.String())
				cur.Reset()
				hasToken = false
			}
		default:
			cur.WriteRune(r)
			hasToken = true
		}
	}
	if escaped || inSingle || inDouble {
		return nil, errors.New("unterminated quote or escape sequence in command")
	}
	if hasToken {
		out = append(out, cur.String())
	}
	return out, nil
}

func (p *Plugin) toolGHProxy(ctx context.Context, host *pluginsdk.HostClient, sessionID, inputJSON string) (*pluginv1.CallToolResponse, error) {
	loc := pluginsdk.LocaleFromContext(ctx)
	parsed, err := parseGHProxyInvocation(inputJSON)
	if err != nil {
		return toolErr(err.Error()), nil
	}
	if len(parsed.Tokens) == 0 {
		return toolErr(t(loc, "tools.err_gh_empty_command", nil)), nil
	}

	cmd := strings.ToLower(strings.TrimSpace(parsed.Tokens[0]))
	rest := parsed.Tokens[1:]
	cmdSummary := truncateText(strings.Join(parsed.Tokens, " "), 80)

	reportGitHubProgress(ctx, host, &pluginv1.ReportToolProgressRequest{
		Headline:    localizedPair(loc, fmt.Sprintf("正在执行 %s", cmdSummary), fmt.Sprintf("Running %s", cmdSummary)),
		Icon:        "terminal",
		Tone:        "primary",
		Percent:     int32Ptr(35),
		CurrentStep: 1,
		TotalSteps:  1,
		Steps: []*pluginv1.PluginTimelineProgressStep{
			{Id: "exec", Label: cmdSummary, Status: "running"},
		},
	})

	var resp *pluginv1.CallToolResponse
	var callErr error
	switch cmd {
	case "check", "checks":
		resp, callErr = p.ghProxyChecks(ctx, host, sessionID, parsed.Owner, parsed.Repo, rest)
	case "auth":
		resp, callErr = p.ghProxyAuth(ctx, host, rest)
	case "status":
		resp, callErr = p.ghProxyStatus(ctx, host, parsed.Owner, parsed.Repo)
	case "pr":
		resp, callErr = p.ghProxyPR(ctx, host, sessionID, parsed.Owner, parsed.Repo, rest)
	case "issue":
		resp, callErr = p.ghProxyIssue(ctx, host, sessionID, parsed.Owner, parsed.Repo, rest)
	case "run":
		resp, callErr = p.ghProxyRun(ctx, host, sessionID, parsed.Owner, parsed.Repo, rest)
	case "workflow":
		resp, callErr = p.ghProxyWorkflow(ctx, host, sessionID, parsed.Owner, parsed.Repo, rest)
	case "repo":
		resp, callErr = p.ghProxyRepo(ctx, host, parsed.Owner, parsed.Repo, rest)
	case "release":
		resp, callErr = p.ghProxyRelease(ctx, host, sessionID, parsed.Owner, parsed.Repo, rest)
	case "commit", "commits":
		resp, callErr = p.ghProxyCommit(ctx, host, sessionID, parsed.Owner, parsed.Repo, rest)
	case "search":
		resp, callErr = p.ghProxySearch(ctx, host, rest)
	case "api":
		resp, callErr = p.ghProxyAPI(ctx, host, sessionID, parsed.Owner, parsed.Repo, rest)
	default:
		resp = toolErr(t(loc, "tools.err_gh_unsupported_cmd", map[string]string{"command": cmd}))
	}
	if resp != nil && resp.TimelineCard == nil {
		resp.TimelineCard = buildGHProxyTimelineCard(loc, cmd, cmdSummary, resp)
	}
	return resp, callErr
}

func buildGHProxyTimelineCard(locale, cmd, cmdSummary string, resp *pluginv1.CallToolResponse) *pluginv1.PluginTimelineCard {
	if resp == nil {
		return nil
	}
	if !resp.GetOk() {
		return buildGitHubTimelineCard(
			localizedPair(locale, fmt.Sprintf("执行 gh %s 失败", cmdSummary), fmt.Sprintf("gh %s failed", cmdSummary)),
			truncateText(resp.GetErrorMessage(), 160),
			"x-circle",
			"destructive",
			[]*pluginv1.PluginTimelineBadge{{Label: localizedPair(locale, "失败", "Failed"), Tone: "destructive"}},
			[]*pluginv1.PluginTimelineField{{Label: localizedPair(locale, "命令", "Command"), Value: "gh " + cmdSummary, Monospace: true}},
			nil,
			"",
			nil,
		)
	}

	var data map[string]any
	if raw := strings.TrimSpace(resp.GetOutputJson()); raw != "" && strings.HasPrefix(raw, "{") {
		_ = json.Unmarshal([]byte(raw), &data)
	}

	repoSlug := readJSONString(data, "repo")
	prNum := readJSONInt(data, "pr_number")
	num := readJSONInt(data, "number")
	runID := readJSONInt(data, "run_id")
	sha := readJSONString(data, "sha")
	summaryText := readJSONString(data, "summary")
	tone := firstNonEmpty(readJSONString(data, "tone"), "done")
	if tone == "primary" {
		tone = "done"
	}

	icon := "terminal"
	switch cmd {
	case "check", "checks":
		icon = "activity"
	case "pr":
		icon = "git-pull-request"
	case "issue":
		icon = "circle-dot"
	case "run", "workflow":
		icon = "play"
	case "commit", "commits":
		icon = "git-commit-horizontal"
	}

	fields := []*pluginv1.PluginTimelineField{
		{Label: localizedPair(locale, "命令", "Command"), Value: "gh " + cmdSummary, Monospace: true},
	}
	if repoSlug != "" {
		fields = append(fields, &pluginv1.PluginTimelineField{Label: localizedPair(locale, "仓库", "Repository"), Value: repoSlug, Monospace: true})
	}
	if summaryText != "" {
		fields = append(fields, &pluginv1.PluginTimelineField{Label: localizedPair(locale, "摘要", "Summary"), Value: truncateText(summaryText, 120)})
	} else if cnt := readJSONInt(data, "count"); cnt > 0 {
		fields = append(fields, &pluginv1.PluginTimelineField{Label: localizedPair(locale, "数量", "Count"), Value: strconv.Itoa(cnt), Monospace: true})
	} else if total := readJSONInt(data, "total_count"); total > 0 {
		fields = append(fields, &pluginv1.PluginTimelineField{Label: localizedPair(locale, "总数", "Total"), Value: strconv.Itoa(total), Monospace: true})
	}

	var actions []*pluginv1.PluginTimelineAction
	if repoSlug != "" {
		switch {
		case (cmd == "check" || cmd == "checks") && prNum > 0:
			actions = append(actions, &pluginv1.PluginTimelineAction{
				Id:          "gh_open_pr_checks",
				Label:       localizedPair(locale, "查看检查详情", "Open Checks"),
				Icon:        "git-pull-request",
				Tone:        "primary",
				Kind:        "open_view",
				TargetId:    formatPRViewID(repoSlug, prNum),
				PayloadJson: `{"openSheet":true,"initialState":{"detail_tab":"checks"}}`,
			})
		case cmd == "pr" && (num > 0 || prNum > 0):
			targetNum := num
			if targetNum <= 0 {
				targetNum = prNum
			}
			payload := `{"openSheet":true}`
			if strings.Contains(strings.ToLower(cmdSummary), "check") {
				payload = `{"openSheet":true,"initialState":{"detail_tab":"checks"}}`
			}
			actions = append(actions, &pluginv1.PluginTimelineAction{
				Id:          "gh_open_pr",
				Label:       localizedPair(locale, "打开 PR", "Open PR"),
				Icon:        "git-pull-request",
				Tone:        "primary",
				Kind:        "open_view",
				TargetId:    formatPRViewID(repoSlug, targetNum),
				PayloadJson: payload,
			})
		case cmd == "issue" && num > 0:
			actions = append(actions, &pluginv1.PluginTimelineAction{
				Id:          "gh_open_issue",
				Label:       localizedPair(locale, "打开 Issue", "Open Issue"),
				Icon:        "circle-dot",
				Tone:        "primary",
				Kind:        "open_view",
				TargetId:    formatIssueViewID(repoSlug, num),
				PayloadJson: `{"openSheet":true}`,
			})
		case cmd == "run" && runID > 0:
			actions = append(actions, &pluginv1.PluginTimelineAction{
				Id:          "gh_open_run",
				Label:       localizedPair(locale, "查看流水线", "Open Run"),
				Icon:        "play",
				Tone:        "primary",
				Kind:        "open_view",
				TargetId:    formatRunViewID(repoSlug, int64(runID)),
				PayloadJson: `{"openSheet":true}`,
			})
		case (cmd == "commit" || cmd == "commits") && sha != "":
			actions = append(actions, &pluginv1.PluginTimelineAction{
				Id:          "gh_open_commit",
				Label:       localizedPair(locale, "查看提交", "Open Commit"),
				Icon:        "git-commit-horizontal",
				Tone:        "primary",
				Kind:        "open_view",
				TargetId:    formatCommitViewID(repoSlug, sha),
				PayloadJson: `{"openSheet":true}`,
			})
		}
	}

	return buildGitHubTimelineCard(
		localizedPair(locale, fmt.Sprintf("已执行 gh %s", cmdSummary), fmt.Sprintf("Ran gh %s", cmdSummary)),
		firstNonEmpty(summaryText, repoSlug),
		icon,
		tone,
		nil,
		fields,
		actions,
		"",
		nil,
	)
}

func readJSONString(m map[string]any, key string) string {
	if len(m) == 0 {
		return ""
	}
	if v, ok := m[key].(string); ok {
		return strings.TrimSpace(v)
	}
	return ""
}

func readJSONInt(m map[string]any, key string) int {
	if len(m) == 0 {
		return 0
	}
	switch v := m[key].(type) {
	case float64:
		return int(v)
	case int:
		return v
	case int64:
		return int(v)
	default:
		return 0
	}
}

// ==============================
// 各子命令纯 Go API 代理实现
// ==============================

func (p *Plugin) ghProxyChecks(ctx context.Context, host *pluginsdk.HostClient, sessionID, owner, repo string, args []string) (*pluginv1.CallToolResponse, error) {
	loc := pluginsdk.LocaleFromContext(ctx)
	target, err := p.resolveTargetRepo(ctx, host, owner, repo, "")
	if err != nil {
		return toolErr(err.Error()), nil
	}

	pos, _ := parseSimpleFlags(args)
	var (
		ref      string
		prNumber int
		pr       *ghPullRequest
	)
	if len(pos) > 0 {
		rawArg := strings.TrimPrefix(strings.TrimSpace(pos[0]), "#")
		if num, convErr := strconv.Atoi(rawArg); convErr == nil && num > 0 {
			prNumber = num
		} else {
			ref = rawArg
		}
	}

	if prNumber > 0 {
		fetched, pErr := p.fetchPullRequest(ctx, host, target.Owner, target.Repo, prNumber)
		if pErr != nil {
			return toolErr(pErr.Error()), nil
		}
		pr = fetched
		ref = fetched.Head.SHA
		p.autoTrackMCPEntity(ctx, host, sessionID, buildPRBoardTrack(target, fetched))
	} else if ref == "" && target.Branch != "" {
		// 优先尝试查找当前分支对应的开放 PR，精准对齐 `gh pr checks` 体验。
		if prs, pErr := p.fetchPullRequests(ctx, host, target.Owner, target.Repo, "open", 5, target.Owner+":"+target.Branch); pErr == nil && len(prs) > 0 {
			pr = &prs[0]
			prNumber = prs[0].Number
			ref = firstNonEmpty(prs[0].Head.SHA, target.HeadSHA, target.Branch)
			p.autoTrackMCPEntity(ctx, host, sessionID, buildPRBoardTrack(target, pr))
		}
	}
	if ref == "" {
		ref = firstNonEmpty(target.HeadSHA, target.Branch)
	}
	if ref == "" {
		return toolErr(t(loc, "tools.err_missing_ref", nil)), nil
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
		checkRuns, runsErr = p.fetchCheckRuns(ctx, host, target.Owner, target.Repo, ref)
	}()
	go func() {
		defer wg.Done()
		apiPath := fmt.Sprintf("repos/%s/%s/commits/%s/status", url.PathEscape(target.Owner), url.PathEscape(target.Repo), url.PathEscape(ref))
		statusErr = p.githubGetPath(ctx, host, apiPath, &statusResp)
	}()
	wg.Wait()

	if runsErr != nil && statusErr != nil {
		return toolErr(runsErr.Error()), nil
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
	cs := summarizeCheckRuns(merged, loc)
	out := map[string]any{
		"repo":        target.Slug(),
		"ref":         ref,
		"summary":     cs.Text,
		"tone":        cs.Tone,
		"total_count": len(merged),
		"checks":      merged,
	}
	if pr != nil {
		out["pr_number"] = pr.Number
		out["pr_title"] = pr.Title
		out["pr_url"] = pr.HTMLURL
	}
	return toolJSON(out), nil
}

func (p *Plugin) ghProxyAuth(ctx context.Context, host *pluginsdk.HostClient, args []string) (*pluginv1.CallToolResponse, error) {
	loc := pluginsdk.LocaleFromContext(ctx)
	sub := ""
	if len(args) > 0 {
		sub = strings.ToLower(strings.TrimSpace(args[0]))
	}
	if sub != "" && sub != "status" {
		return toolErr(t(loc, "tools.err_gh_unsupported_cmd", map[string]string{"command": "auth " + sub})), nil
	}
	configured, meta := p.readAccountStatus(ctx, host)
	ghHost := p.resolveGitHubHost(ctx, host)
	res := map[string]any{
		"host":       ghHost,
		"configured": configured,
		"mode":       "anonymous",
	}
	if configured {
		res["mode"] = "authenticated"
		if meta != nil {
			res["login"] = meta.GetAccountLogin()
			res["auth_method"] = meta.GetAuthMethod()
			res["scopes"] = meta.GetScopes()
			if meta.GetHost() != "" {
				res["host"] = meta.GetHost()
			}
		}
	} else if meta != nil && strings.EqualFold(meta.GetAuthMethod(), "gh_cli_available") {
		res["local_gh_available"] = true
		res["local_gh_login"] = meta.GetAccountLogin()
	}
	return toolJSON(res), nil
}

func (p *Plugin) ghProxyStatus(ctx context.Context, host *pluginsdk.HostClient, owner, repo string) (*pluginv1.CallToolResponse, error) {
	configured, meta := p.readAccountStatus(ctx, host)
	target, repoErr := p.resolveTargetRepo(ctx, host, owner, repo, "")
	out := map[string]any{
		"authenticated": configured,
		"host":          p.resolveGitHubHost(ctx, host),
	}
	if configured && meta != nil {
		out["login"] = meta.GetAccountLogin()
		out["auth_method"] = meta.GetAuthMethod()
	}
	if repoErr == nil {
		out["repo"] = target.Slug()
		out["branch"] = target.Branch
		out["head_sha"] = target.HeadSHA
		if prs, err := p.fetchPullRequests(ctx, host, target.Owner, target.Repo, "open", 10); err == nil {
			out["open_prs_count"] = len(prs)
			out["open_prs"] = prs
		}
	}
	return toolJSON(out), nil
}

func (p *Plugin) ghProxyPR(ctx context.Context, host *pluginsdk.HostClient, sessionID, owner, repo string, args []string) (*pluginv1.CallToolResponse, error) {
	loc := pluginsdk.LocaleFromContext(ctx)
	if len(args) == 0 {
		return toolErr(t(loc, "tools.err_gh_unsupported_cmd", map[string]string{"command": "pr"})), nil
	}
	sub := strings.ToLower(strings.TrimSpace(args[0]))
	subArgs := args[1:]

	switch sub {
	case "checks", "check":
		return p.ghProxyChecks(ctx, host, sessionID, owner, repo, subArgs)

	case "list", "ls":
		_, flags := parseSimpleFlags(subArgs)
		in := map[string]any{
			"owner":  owner,
			"repo":   repo,
			"state":  firstNonEmpty(flags.get("state", "s"), "open"),
			"author": flags.get("author", "A"),
			"head":   flags.get("head", "H"),
			"limit":  parseIntFlag(flags.get("limit", "L"), ghProxyDefaultLimit, ghProxyMaxLimit),
		}
		raw, _ := json.Marshal(in)
		return p.toolListPullRequests(ctx, host, string(raw))

	case "view":
		pos, _ := parseSimpleFlags(subArgs)
		num, target, err := p.resolvePRNumberOrCurrentBranch(ctx, host, owner, repo, pos)
		if err != nil {
			return toolErr(err.Error()), nil
		}
		raw, _ := json.Marshal(map[string]any{"owner": target.Owner, "repo": target.Repo, "number": num})
		return p.toolGetPullRequest(ctx, host, sessionID, string(raw))

	case "diff":
		pos, flags := parseSimpleFlags(subArgs)
		num, target, err := p.resolvePRNumberOrCurrentBranch(ctx, host, owner, repo, pos)
		if err != nil {
			return toolErr(err.Error()), nil
		}
		if flags.has("name-only") {
			raw, _ := json.Marshal(map[string]any{"owner": target.Owner, "repo": target.Repo, "number": num})
			return p.toolGetPullRequestFiles(ctx, host, sessionID, string(raw))
		}
		raw, _ := json.Marshal(map[string]any{
			"owner":  target.Owner,
			"repo":   target.Repo,
			"number": num,
			"path":   flags.get("path"),
		})
		return p.toolGetPullRequestDiff(ctx, host, sessionID, string(raw))

	case "files":
		pos, flags := parseSimpleFlags(subArgs)
		num, target, err := p.resolvePRNumberOrCurrentBranch(ctx, host, owner, repo, pos)
		if err != nil {
			return toolErr(err.Error()), nil
		}
		raw, _ := json.Marshal(map[string]any{
			"owner":  target.Owner,
			"repo":   target.Repo,
			"number": num,
			"limit":  parseIntFlag(flags.get("limit", "L"), 100, 300),
		})
		return p.toolGetPullRequestFiles(ctx, host, sessionID, string(raw))

	case "status":
		target, err := p.resolveTargetRepo(ctx, host, owner, repo, "")
		if err != nil {
			return toolErr(err.Error()), nil
		}
		prs, pErr := p.fetchPullRequests(ctx, host, target.Owner, target.Repo, "open", 20)
		if pErr != nil {
			return toolErr(pErr.Error()), nil
		}
		ordered := prioritizeCurrentBranchPRs(prs, target.Branch, target.HeadSHA)
		var current *ghPullRequest
		if len(ordered) > 0 && isCurrentBranchPR(ordered[0], target.Branch, target.HeadSHA) {
			cp := ordered[0]
			current = &cp
		}
		return toolJSON(map[string]any{
			"repo":              target.Slug(),
			"current_branch":    target.Branch,
			"current_branch_pr": current,
			"open_prs":          ordered,
		}), nil

	case "create":
		_, flags := parseSimpleFlags(subArgs)
		raw, _ := json.Marshal(map[string]any{
			"owner": owner,
			"repo":  repo,
			"title": flags.get("title", "t"),
			"body":  flags.get("body", "b"),
			"head":  flags.get("head", "H"),
			"base":  flags.get("base", "B"),
			"draft": flags.has("draft", "d"),
		})
		return p.toolCreatePullRequest(ctx, host, sessionID, string(raw))

	case "comment":
		pos, flags := parseSimpleFlags(subArgs)
		num, target, err := p.resolvePRNumberOrCurrentBranch(ctx, host, owner, repo, pos)
		if err != nil {
			return toolErr(err.Error()), nil
		}
		raw, _ := json.Marshal(map[string]any{
			"owner":  target.Owner,
			"repo":   target.Repo,
			"number": num,
			"body":   flags.get("body", "b"),
		})
		return p.toolCommentIssueOrPR(ctx, host, sessionID, string(raw))

	case "review":
		pos, flags := parseSimpleFlags(subArgs)
		num, target, err := p.resolvePRNumberOrCurrentBranch(ctx, host, owner, repo, pos)
		if err != nil {
			return toolErr(err.Error()), nil
		}
		event := "COMMENT"
		switch {
		case flags.has("approve", "a"):
			event = "APPROVE"
		case flags.has("request-changes", "r"):
			event = "REQUEST_CHANGES"
		}
		body := flags.get("body", "b")
		if event != "APPROVE" && strings.TrimSpace(body) == "" {
			return toolErr(t(loc, "tools.err_invalid_comment", nil)), nil
		}
		payload := map[string]any{"event": event}
		if strings.TrimSpace(body) != "" {
			payload["body"] = body
		}
		apiPath := fmt.Sprintf("repos/%s/%s/pulls/%d/reviews", url.PathEscape(target.Owner), url.PathEscape(target.Repo), num)
		var out map[string]any
		if rErr := p.githubPostPath(ctx, host, apiPath, payload, &out); rErr != nil {
			return toolErr(rErr.Error()), nil
		}
		p.invalidateHTTPCache()
		p.trackPRByNumberWithoutNotify(ctx, host, sessionID, target, num)
		p.emitMutationRefresh(ctx, host, sessionID, formatPRViewID(target.Slug(), num), "", true)
		return toolJSON(map[string]any{
			"ok":     true,
			"repo":   target.Slug(),
			"number": num,
			"event":  event,
			"review": out,
		}), nil

	case "merge":
		pos, flags := parseSimpleFlags(subArgs)
		num, target, err := p.resolvePRNumberOrCurrentBranch(ctx, host, owner, repo, pos)
		if err != nil {
			return toolErr(err.Error()), nil
		}
		mergeMethod := "merge"
		switch {
		case flags.has("squash", "s"):
			mergeMethod = "squash"
		case flags.has("rebase", "r"):
			mergeMethod = "rebase"
		}
		payload := map[string]any{"merge_method": mergeMethod}
		if title := flags.get("subject", "t"); title != "" {
			payload["commit_title"] = title
		}
		if body := flags.get("body", "b"); body != "" {
			payload["commit_message"] = body
		}
		apiPath := fmt.Sprintf("repos/%s/%s/pulls/%d/merge", url.PathEscape(target.Owner), url.PathEscape(target.Repo), num)
		var out map[string]any
		if mErr := p.githubRequestPath(ctx, host, http.MethodPut, apiPath, nil, payload, &out); mErr != nil {
			return toolErr(mErr.Error()), nil
		}
		p.invalidateHTTPCache()
		p.trackPRByNumberWithoutNotify(ctx, host, sessionID, target, num)
		p.emitMutationRefresh(ctx, host, sessionID, formatPRViewID(target.Slug(), num), "", true)
		return toolJSON(map[string]any{
			"ok":           true,
			"repo":         target.Slug(),
			"number":       num,
			"merge_method": mergeMethod,
			"result":       out,
		}), nil

	case "close", "reopen":
		pos, flags := parseSimpleFlags(subArgs)
		num, target, err := p.resolvePRNumberOrCurrentBranch(ctx, host, owner, repo, pos)
		if err != nil {
			return toolErr(err.Error()), nil
		}
		commentPosted := false
		if comment := flags.get("comment", "c"); comment != "" {
			cPath := fmt.Sprintf("repos/%s/%s/issues/%d/comments", url.PathEscape(target.Owner), url.PathEscape(target.Repo), num)
			if cErr := p.githubPostPath(ctx, host, cPath, map[string]string{"body": comment}, nil); cErr != nil {
				return toolErr(cErr.Error()), nil
			}
			commentPosted = true
		}
		nextState := "closed"
		if sub == "reopen" {
			nextState = "open"
		}
		apiPath := fmt.Sprintf("repos/%s/%s/pulls/%d", url.PathEscape(target.Owner), url.PathEscape(target.Repo), num)
		var pr ghPullRequest
		if uErr := p.githubRequestPath(ctx, host, http.MethodPatch, apiPath, nil, map[string]any{"state": nextState}, &pr); uErr != nil {
			if commentPosted {
				// 前置评论已真实写入，即使后续状态 PATCH 失败亦须清缓存并刷新视图与看板。
				p.invalidateHTTPCache()
				p.trackPRByNumberWithoutNotify(ctx, host, sessionID, target, num)
				p.emitMutationRefresh(ctx, host, sessionID, formatPRViewID(target.Slug(), num), "", true)
			}
			return toolErr(uErr.Error()), nil
		}
		p.invalidateHTTPCache()
		if pr.Number <= 0 {
			pr.Number = num
		}
		p.upsertMCPEntityTrackOnly(ctx, host, sessionID, buildPRBoardTrack(target, &pr))
		p.emitMutationRefresh(ctx, host, sessionID, formatPRViewID(target.Slug(), pr.Number), "", true)
		return toolJSON(map[string]any{
			"ok":     true,
			"repo":   target.Slug(),
			"number": pr.Number,
			"state":  prDisplayState(&pr),
			"url":    pr.HTMLURL,
		}), nil

	case "edit":
		pos, flags := parseSimpleFlags(subArgs)
		num, target, err := p.resolvePRNumberOrCurrentBranch(ctx, host, owner, repo, pos)
		if err != nil {
			return toolErr(err.Error()), nil
		}
		payload := map[string]any{}
		if title := flags.get("title", "t"); title != "" {
			payload["title"] = title
		}
		if body := flags.get("body", "b"); body != "" {
			payload["body"] = body
		}
		if base := flags.get("base", "B"); base != "" {
			payload["base"] = base
		}
		if len(payload) == 0 {
			return toolErr(t(loc, "tools.err_gh_missing_edit_fields", nil)), nil
		}
		apiPath := fmt.Sprintf("repos/%s/%s/pulls/%d", url.PathEscape(target.Owner), url.PathEscape(target.Repo), num)
		var pr ghPullRequest
		if uErr := p.githubRequestPath(ctx, host, http.MethodPatch, apiPath, nil, payload, &pr); uErr != nil {
			return toolErr(uErr.Error()), nil
		}
		p.invalidateHTTPCache()
		if pr.Number <= 0 {
			pr.Number = num
		}
		p.upsertMCPEntityTrackOnly(ctx, host, sessionID, buildPRBoardTrack(target, &pr))
		p.emitMutationRefresh(ctx, host, sessionID, formatPRViewID(target.Slug(), pr.Number), "", true)
		return toolJSON(map[string]any{
			"ok":     true,
			"repo":   target.Slug(),
			"number": pr.Number,
			"title":  pr.Title,
			"state":  prDisplayState(&pr),
			"url":    pr.HTMLURL,
		}), nil

	default:
		return toolErr(t(loc, "tools.err_gh_unsupported_cmd", map[string]string{"command": "pr " + sub})), nil
	}
}

func (p *Plugin) ghProxyIssue(ctx context.Context, host *pluginsdk.HostClient, sessionID, owner, repo string, args []string) (*pluginv1.CallToolResponse, error) {
	loc := pluginsdk.LocaleFromContext(ctx)
	if len(args) == 0 {
		return toolErr(t(loc, "tools.err_gh_unsupported_cmd", map[string]string{"command": "issue"})), nil
	}
	sub := strings.ToLower(strings.TrimSpace(args[0]))
	subArgs := args[1:]

	switch sub {
	case "list", "ls":
		_, flags := parseSimpleFlags(subArgs)
		raw, _ := json.Marshal(map[string]any{
			"owner": owner,
			"repo":  repo,
			"state": firstNonEmpty(flags.get("state", "s"), "open"),
			"limit": parseIntFlag(flags.get("limit", "L"), ghProxyDefaultLimit, ghProxyMaxLimit),
		})
		return p.toolListIssues(ctx, host, string(raw))

	case "view":
		pos, _ := parseSimpleFlags(subArgs)
		num := parsePositiveNumberArg(pos)
		if num <= 0 {
			return toolErr(t(loc, "tools.err_invalid_issue_number", nil)), nil
		}
		raw, _ := json.Marshal(map[string]any{"owner": owner, "repo": repo, "number": num})
		return p.toolGetIssue(ctx, host, sessionID, string(raw))

	case "create":
		_, flags := parseSimpleFlags(subArgs)
		raw, _ := json.Marshal(map[string]any{
			"owner":  owner,
			"repo":   repo,
			"title":  flags.get("title", "t"),
			"body":   flags.get("body", "b"),
			"labels": flags.all("label", "l"),
		})
		return p.toolCreateIssue(ctx, host, sessionID, string(raw))

	case "comment":
		pos, flags := parseSimpleFlags(subArgs)
		num := parsePositiveNumberArg(pos)
		if num <= 0 {
			return toolErr(t(loc, "tools.err_invalid_issue_number", nil)), nil
		}
		raw, _ := json.Marshal(map[string]any{
			"owner":  owner,
			"repo":   repo,
			"number": num,
			"body":   flags.get("body", "b"),
		})
		return p.toolCommentIssueOrPR(ctx, host, sessionID, string(raw))

	case "close", "reopen":
		pos, flags := parseSimpleFlags(subArgs)
		num := parsePositiveNumberArg(pos)
		if num <= 0 {
			return toolErr(t(loc, "tools.err_invalid_issue_number", nil)), nil
		}
		target, err := p.resolveTargetRepo(ctx, host, owner, repo, "")
		if err != nil {
			return toolErr(err.Error()), nil
		}
		commentPosted := false
		if comment := flags.get("comment", "c"); comment != "" {
			cPath := fmt.Sprintf("repos/%s/%s/issues/%d/comments", url.PathEscape(target.Owner), url.PathEscape(target.Repo), num)
			if cErr := p.githubPostPath(ctx, host, cPath, map[string]string{"body": comment}, nil); cErr != nil {
				return toolErr(cErr.Error()), nil
			}
			commentPosted = true
		}
		nextState := "closed"
		if sub == "reopen" {
			nextState = "open"
		}
		apiPath := fmt.Sprintf("repos/%s/%s/issues/%d", url.PathEscape(target.Owner), url.PathEscape(target.Repo), num)
		var it ghIssue
		if uErr := p.githubRequestPath(ctx, host, http.MethodPatch, apiPath, nil, map[string]any{"state": nextState}, &it); uErr != nil {
			if commentPosted {
				p.invalidateHTTPCache()
				p.trackIssueByNumberWithoutNotify(ctx, host, sessionID, target, num)
				p.emitMutationRefresh(ctx, host, sessionID, formatIssueViewID(target.Slug(), num), "", true)
			}
			return toolErr(uErr.Error()), nil
		}
		p.invalidateHTTPCache()
		if it.Number <= 0 {
			it.Number = num
		}
		p.upsertMCPEntityTrackOnly(ctx, host, sessionID, buildIssueBoardTrack(target, &it))
		p.emitMutationRefresh(ctx, host, sessionID, formatIssueViewID(target.Slug(), it.Number), "", true)
		return toolJSON(map[string]any{
			"ok":     true,
			"repo":   target.Slug(),
			"number": it.Number,
			"state":  it.State,
			"url":    it.HTMLURL,
		}), nil

	case "edit":
		pos, flags := parseSimpleFlags(subArgs)
		num := parsePositiveNumberArg(pos)
		if num <= 0 {
			return toolErr(t(loc, "tools.err_invalid_issue_number", nil)), nil
		}
		target, err := p.resolveTargetRepo(ctx, host, owner, repo, "")
		if err != nil {
			return toolErr(err.Error()), nil
		}
		payload := map[string]any{}
		if title := flags.get("title", "t"); title != "" {
			payload["title"] = title
		}
		if body := flags.get("body", "b"); body != "" {
			payload["body"] = body
		}
		if len(payload) == 0 {
			return toolErr(t(loc, "tools.err_gh_missing_edit_fields", nil)), nil
		}
		apiPath := fmt.Sprintf("repos/%s/%s/issues/%d", url.PathEscape(target.Owner), url.PathEscape(target.Repo), num)
		var it ghIssue
		if uErr := p.githubRequestPath(ctx, host, http.MethodPatch, apiPath, nil, payload, &it); uErr != nil {
			return toolErr(uErr.Error()), nil
		}
		p.invalidateHTTPCache()
		if it.Number <= 0 {
			it.Number = num
		}
		p.upsertMCPEntityTrackOnly(ctx, host, sessionID, buildIssueBoardTrack(target, &it))
		p.emitMutationRefresh(ctx, host, sessionID, formatIssueViewID(target.Slug(), it.Number), "", true)
		return toolJSON(map[string]any{
			"ok":     true,
			"repo":   target.Slug(),
			"number": it.Number,
			"title":  it.Title,
			"state":  it.State,
			"url":    it.HTMLURL,
		}), nil

	default:
		return toolErr(t(loc, "tools.err_gh_unsupported_cmd", map[string]string{"command": "issue " + sub})), nil
	}
}

func (p *Plugin) ghProxyRun(ctx context.Context, host *pluginsdk.HostClient, sessionID, owner, repo string, args []string) (*pluginv1.CallToolResponse, error) {
	loc := pluginsdk.LocaleFromContext(ctx)
	if len(args) == 0 {
		return toolErr(t(loc, "tools.err_gh_unsupported_cmd", map[string]string{"command": "run"})), nil
	}
	target, err := p.resolveTargetRepo(ctx, host, owner, repo, "")
	if err != nil {
		return toolErr(err.Error()), nil
	}
	sub := strings.ToLower(strings.TrimSpace(args[0]))
	pos, flags := parseSimpleFlags(args[1:])

	switch sub {
	case "list", "ls":
		limit := parseIntFlag(flags.get("limit", "L"), ghProxyDefaultLimit, ghProxyMaxLimit)
		q := url.Values{}
		q.Set("per_page", strconv.Itoa(limit))
		if b := flags.get("branch", "b"); b != "" {
			q.Set("branch", b)
		}
		if st := flags.get("status", "s"); st != "" {
			q.Set("status", st)
		}
		apiPath := fmt.Sprintf("repos/%s/%s/actions/runs?%s", url.PathEscape(target.Owner), url.PathEscape(target.Repo), q.Encode())
		var resp map[string]any
		if gErr := p.githubGetPath(ctx, host, apiPath, &resp); gErr != nil {
			return toolErr(gErr.Error()), nil
		}
		return toolJSON(map[string]any{"repo": target.Slug(), "runs": resp["workflow_runs"], "total_count": resp["total_count"]}), nil

	case "view":
		runID := ""
		if len(pos) > 0 {
			runID = strings.TrimSpace(pos[0])
		}
		if runID == "" {
			// 未指定 run ID 时自动查看最新一条 workflow run。
			listPath := fmt.Sprintf("repos/%s/%s/actions/runs?per_page=1", url.PathEscape(target.Owner), url.PathEscape(target.Repo))
			var listResp struct {
				WorkflowRuns []struct {
					ID int64 `json:"id"`
				} `json:"workflow_runs"`
			}
			if gErr := p.githubGetPath(ctx, host, listPath, &listResp); gErr != nil || len(listResp.WorkflowRuns) == 0 {
				if gErr != nil {
					return toolErr(gErr.Error()), nil
				}
				return toolErr(t(loc, "client.err_not_found", nil)), nil
			}
			runID = strconv.FormatInt(listResp.WorkflowRuns[0].ID, 10)
		}
		var (
			runDetail map[string]any
			jobsResp  map[string]any
			runErr    error
			jobsErr   error
			wg        sync.WaitGroup
		)
		wg.Add(2)
		go func() {
			defer wg.Done()
			runPath := fmt.Sprintf("repos/%s/%s/actions/runs/%s", url.PathEscape(target.Owner), url.PathEscape(target.Repo), url.PathEscape(runID))
			runErr = p.githubGetPath(ctx, host, runPath, &runDetail)
		}()
		go func() {
			defer wg.Done()
			jobsPath := fmt.Sprintf("repos/%s/%s/actions/runs/%s/jobs?per_page=50", url.PathEscape(target.Owner), url.PathEscape(target.Repo), url.PathEscape(runID))
			jobsErr = p.githubGetPath(ctx, host, jobsPath, &jobsResp)
		}()
		wg.Wait()
		if runErr != nil {
			return toolErr(runErr.Error()), nil
		}
		out := map[string]any{"repo": target.Slug(), "run": runDetail}
		if jobsErr == nil && jobsResp != nil {
			out["jobs"] = jobsResp["jobs"]
		}
		return toolJSON(out), nil

	case "rerun":
		if len(pos) == 0 {
			return toolErr(t(loc, "tools.err_gh_missing_run_id", nil)), nil
		}
		suffix := "rerun"
		if flags.has("failed") {
			suffix = "rerun-failed-jobs"
		}
		apiPath := fmt.Sprintf("repos/%s/%s/actions/runs/%s/%s", url.PathEscape(target.Owner), url.PathEscape(target.Repo), url.PathEscape(strings.TrimSpace(pos[0])), suffix)
		if pErr := p.githubPostPath(ctx, host, apiPath, map[string]any{}, nil); pErr != nil {
			return toolErr(pErr.Error()), nil
		}
		p.invalidateHTTPCache()
		p.emitMutationRefresh(ctx, host, sessionID, "main", "", true)
		return toolJSON(map[string]any{"ok": true, "repo": target.Slug(), "run_id": pos[0], "action": suffix}), nil

	case "cancel":
		if len(pos) == 0 {
			return toolErr(t(loc, "tools.err_gh_missing_run_id", nil)), nil
		}
		apiPath := fmt.Sprintf("repos/%s/%s/actions/runs/%s/cancel", url.PathEscape(target.Owner), url.PathEscape(target.Repo), url.PathEscape(strings.TrimSpace(pos[0])))
		if pErr := p.githubPostPath(ctx, host, apiPath, map[string]any{}, nil); pErr != nil {
			return toolErr(pErr.Error()), nil
		}
		p.invalidateHTTPCache()
		p.emitMutationRefresh(ctx, host, sessionID, "main", "", true)
		return toolJSON(map[string]any{"ok": true, "repo": target.Slug(), "run_id": pos[0], "action": "cancel"}), nil

	default:
		return toolErr(t(loc, "tools.err_gh_unsupported_cmd", map[string]string{"command": "run " + sub})), nil
	}
}

func (p *Plugin) ghProxyWorkflow(ctx context.Context, host *pluginsdk.HostClient, sessionID, owner, repo string, args []string) (*pluginv1.CallToolResponse, error) {
	loc := pluginsdk.LocaleFromContext(ctx)
	if len(args) == 0 {
		return toolErr(t(loc, "tools.err_gh_unsupported_cmd", map[string]string{"command": "workflow"})), nil
	}
	target, err := p.resolveTargetRepo(ctx, host, owner, repo, "")
	if err != nil {
		return toolErr(err.Error()), nil
	}
	sub := strings.ToLower(strings.TrimSpace(args[0]))
	pos, flags := parseSimpleFlags(args[1:])

	switch sub {
	case "list", "ls":
		apiPath := fmt.Sprintf("repos/%s/%s/actions/workflows?per_page=50", url.PathEscape(target.Owner), url.PathEscape(target.Repo))
		var resp map[string]any
		if gErr := p.githubGetPath(ctx, host, apiPath, &resp); gErr != nil {
			return toolErr(gErr.Error()), nil
		}
		return toolJSON(map[string]any{"repo": target.Slug(), "workflows": resp["workflows"]}), nil

	case "view":
		if len(pos) == 0 {
			return toolErr(t(loc, "tools.err_gh_missing_workflow", nil)), nil
		}
		apiPath := fmt.Sprintf("repos/%s/%s/actions/workflows/%s", url.PathEscape(target.Owner), url.PathEscape(target.Repo), url.PathEscape(strings.TrimSpace(pos[0])))
		var resp map[string]any
		if gErr := p.githubGetPath(ctx, host, apiPath, &resp); gErr != nil {
			return toolErr(gErr.Error()), nil
		}
		return toolJSON(map[string]any{"repo": target.Slug(), "workflow": resp}), nil

	case "run":
		if len(pos) == 0 {
			return toolErr(t(loc, "tools.err_gh_missing_workflow", nil)), nil
		}
		ref := firstNonEmpty(flags.get("ref", "r"), target.Branch, "main")
		inputs := make(map[string]string)
		for _, kv := range flags.all("raw-field", "f", "field", "F") {
			if k, v, ok := strings.Cut(kv, "="); ok && strings.TrimSpace(k) != "" {
				inputs[strings.TrimSpace(k)] = v
			}
		}
		payload := map[string]any{"ref": ref}
		if len(inputs) > 0 {
			payload["inputs"] = inputs
		}
		apiPath := fmt.Sprintf("repos/%s/%s/actions/workflows/%s/dispatches", url.PathEscape(target.Owner), url.PathEscape(target.Repo), url.PathEscape(strings.TrimSpace(pos[0])))
		if pErr := p.githubPostPath(ctx, host, apiPath, payload, nil); pErr != nil {
			return toolErr(pErr.Error()), nil
		}
		p.invalidateHTTPCache()
		p.emitMutationRefresh(ctx, host, sessionID, "main", "", true)
		return toolJSON(map[string]any{"ok": true, "repo": target.Slug(), "workflow": pos[0], "ref": ref}), nil

	default:
		return toolErr(t(loc, "tools.err_gh_unsupported_cmd", map[string]string{"command": "workflow " + sub})), nil
	}
}

func (p *Plugin) ghProxyRepo(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, args []string) (*pluginv1.CallToolResponse, error) {
	loc := pluginsdk.LocaleFromContext(ctx)
	if len(args) == 0 || strings.ToLower(strings.TrimSpace(args[0])) != "view" {
		return toolErr(t(loc, "tools.err_gh_unsupported_cmd", map[string]string{"command": "repo"})), nil
	}
	pos, _ := parseSimpleFlags(args[1:])
	if len(pos) > 0 {
		if o, r, ok := splitRepoSlug(pos[0]); ok {
			owner, repo = o, r
		}
	}
	target, err := p.resolveTargetRepo(ctx, host, owner, repo, "")
	if err != nil {
		return toolErr(err.Error()), nil
	}
	apiPath := fmt.Sprintf("repos/%s/%s", url.PathEscape(target.Owner), url.PathEscape(target.Repo))
	var resp map[string]any
	if gErr := p.githubGetPath(ctx, host, apiPath, &resp); gErr != nil {
		return toolErr(gErr.Error()), nil
	}
	return toolJSON(resp), nil
}

func (p *Plugin) ghProxyRelease(ctx context.Context, host *pluginsdk.HostClient, sessionID, owner, repo string, args []string) (*pluginv1.CallToolResponse, error) {
	loc := pluginsdk.LocaleFromContext(ctx)
	if len(args) == 0 {
		return toolErr(t(loc, "tools.err_gh_unsupported_cmd", map[string]string{"command": "release"})), nil
	}
	target, err := p.resolveTargetRepo(ctx, host, owner, repo, "")
	if err != nil {
		return toolErr(err.Error()), nil
	}
	sub := strings.ToLower(strings.TrimSpace(args[0]))
	pos, flags := parseSimpleFlags(args[1:])

	switch sub {
	case "list", "ls":
		limit := parseIntFlag(flags.get("limit", "L"), ghProxyDefaultLimit, ghProxyMaxLimit)
		apiPath := fmt.Sprintf("repos/%s/%s/releases?per_page=%d", url.PathEscape(target.Owner), url.PathEscape(target.Repo), limit)
		var releases []map[string]any
		if gErr := p.githubGetPath(ctx, host, apiPath, &releases); gErr != nil {
			return toolErr(gErr.Error()), nil
		}
		return toolJSON(map[string]any{"repo": target.Slug(), "releases": releases}), nil

	case "view":
		apiPath := fmt.Sprintf("repos/%s/%s/releases/latest", url.PathEscape(target.Owner), url.PathEscape(target.Repo))
		if len(pos) > 0 && strings.TrimSpace(pos[0]) != "" {
			apiPath = fmt.Sprintf("repos/%s/%s/releases/tags/%s", url.PathEscape(target.Owner), url.PathEscape(target.Repo), url.PathEscape(strings.TrimSpace(pos[0])))
		}
		var rel map[string]any
		if gErr := p.githubGetPath(ctx, host, apiPath, &rel); gErr != nil {
			return toolErr(gErr.Error()), nil
		}
		return toolJSON(rel), nil

	case "create":
		if len(pos) == 0 || strings.TrimSpace(pos[0]) == "" {
			return toolErr(t(loc, "tools.err_gh_missing_tag", nil)), nil
		}
		tag := strings.TrimSpace(pos[0])
		payload := map[string]any{
			"tag_name":   tag,
			"name":       firstNonEmpty(flags.get("title", "t"), tag),
			"body":       flags.get("notes", "n"),
			"draft":      flags.has("draft", "d"),
			"prerelease": flags.has("prerelease", "p"),
		}
		if tgt := flags.get("target"); tgt != "" {
			payload["target_commitish"] = tgt
		}
		apiPath := fmt.Sprintf("repos/%s/%s/releases", url.PathEscape(target.Owner), url.PathEscape(target.Repo))
		var rel map[string]any
		if pErr := p.githubPostPath(ctx, host, apiPath, payload, &rel); pErr != nil {
			return toolErr(pErr.Error()), nil
		}
		p.invalidateHTTPCache()
		p.emitMutationRefresh(ctx, host, sessionID, "main", "", true)
		return toolJSON(rel), nil

	default:
		return toolErr(t(loc, "tools.err_gh_unsupported_cmd", map[string]string{"command": "release " + sub})), nil
	}
}

func (p *Plugin) ghProxyCommit(ctx context.Context, host *pluginsdk.HostClient, sessionID, owner, repo string, args []string) (*pluginv1.CallToolResponse, error) {
	sub := "list"
	subArgs := args
	if len(args) > 0 {
		cand := strings.ToLower(strings.TrimSpace(args[0]))
		if cand == "list" || cand == "ls" || cand == "view" || cand == "show" {
			sub = cand
			subArgs = args[1:]
		} else if !strings.HasPrefix(args[0], "-") && looksLikeCommitRef(args[0]) {
			sub = "view"
			subArgs = args
		}
	}
	pos, flags := parseSimpleFlags(subArgs)
	if sub == "view" || sub == "show" {
		sha := "HEAD"
		if len(pos) > 0 {
			sha = strings.TrimSpace(pos[0])
		}
		raw, _ := json.Marshal(map[string]any{
			"owner": owner,
			"repo":  repo,
			"sha":   sha,
			"path":  flags.get("path"),
		})
		return p.toolGetCommitChanges(ctx, host, sessionID, string(raw))
	}
	raw, _ := json.Marshal(map[string]any{
		"owner":  owner,
		"repo":   repo,
		"branch": flags.get("branch", "b"),
		"limit":  parseIntFlag(flags.get("limit", "L"), ghProxyDefaultLimit, ghProxyMaxLimit),
	})
	return p.toolListRepoCommits(ctx, host, string(raw))
}

func (p *Plugin) ghProxySearch(ctx context.Context, host *pluginsdk.HostClient, args []string) (*pluginv1.CallToolResponse, error) {
	loc := pluginsdk.LocaleFromContext(ctx)
	if len(args) < 2 {
		return toolErr(t(loc, "tools.err_gh_unsupported_cmd", map[string]string{"command": "search"})), nil
	}
	kind := strings.ToLower(strings.TrimSpace(args[0]))
	pos, flags := parseSimpleFlags(args[1:])
	query := strings.TrimSpace(strings.Join(pos, " "))
	if query == "" {
		return toolErr(t(loc, "tools.err_gh_empty_command", nil)), nil
	}
	limit := parseIntFlag(flags.get("limit", "L"), ghProxyDefaultLimit, ghProxyMaxLimit)

	var endpoint string
	switch kind {
	case "prs":
		endpoint = "search/issues"
		if !strings.Contains(strings.ToLower(query), "is:pr") {
			query = "is:pr " + query
		}
	case "issues":
		endpoint = "search/issues"
		if !strings.Contains(strings.ToLower(query), "is:issue") {
			query = "is:issue " + query
		}
	case "repos":
		endpoint = "search/repositories"
	case "commits":
		endpoint = "search/commits"
	case "code":
		endpoint = "search/code"
	default:
		return toolErr(t(loc, "tools.err_gh_unsupported_cmd", map[string]string{"command": "search " + kind})), nil
	}
	q := url.Values{}
	q.Set("q", query)
	q.Set("per_page", strconv.Itoa(limit))
	var resp map[string]any
	if gErr := p.githubGetPath(ctx, host, endpoint+"?"+q.Encode(), &resp); gErr != nil {
		return toolErr(gErr.Error()), nil
	}
	return toolJSON(resp), nil
}

func (p *Plugin) ghProxyAPI(ctx context.Context, host *pluginsdk.HostClient, sessionID, owner, repo string, args []string) (*pluginv1.CallToolResponse, error) {
	loc := pluginsdk.LocaleFromContext(ctx)
	parsed, parseErr := parseGHAPIRequest(args)
	if parseErr != nil {
		return toolErr(t(loc, "tools.err_gh_missing_flag_value", map[string]string{"error": parseErr.Error()})), nil
	}
	if parsed.HasInputFlag {
		return toolErr(t(loc, "tools.err_gh_input_unsupported", nil)), nil
	}
	endpoint := parsed.Endpoint
	if endpoint == "" {
		return toolErr(t(loc, "tools.err_gh_empty_command", nil)), nil
	}

	if strings.Contains(endpoint, "{owner}") || strings.Contains(endpoint, "{repo}") || strings.Contains(endpoint, "{branch}") {
		target, err := p.resolveTargetRepo(ctx, host, owner, repo, "")
		if err != nil {
			return toolErr(err.Error()), nil
		}
		endpoint = strings.ReplaceAll(endpoint, "{owner}", url.PathEscape(target.Owner))
		endpoint = strings.ReplaceAll(endpoint, "{repo}", url.PathEscape(target.Repo))
		if strings.Contains(endpoint, "{branch}") {
			branchRef := firstNonEmpty(target.Branch, target.HeadSHA)
			if branchRef == "" {
				return toolErr(t(loc, "tools.err_gh_missing_branch", nil)), nil
			}
			endpoint = strings.ReplaceAll(endpoint, "{branch}", url.PathEscape(branchRef))
		}
	}

	method := parsed.Method
	var payload any
	if parsed.IsGraphQL {
		vars := make(map[string]any)
		for k, v := range parsed.Fields {
			if k != "query" {
				vars[k] = v
			}
		}
		gqlBody := map[string]any{"query": parsed.GraphQLQuery}
		if len(vars) > 0 {
			gqlBody["variables"] = vars
		}
		payload = gqlBody
	} else if len(parsed.Fields) > 0 {
		if method == http.MethodGet || method == http.MethodHead {
			q := url.Values{}
			for k, v := range parsed.Fields {
				q.Set(k, fmt.Sprint(v))
			}
			sep := "?"
			if strings.Contains(endpoint, "?") {
				sep = "&"
			}
			endpoint = endpoint + sep + q.Encode()
		} else {
			payload = parsed.Fields
		}
	}

	statusCode, body, truncated, err := p.githubRawRequest(ctx, host, method, endpoint, parsed.Headers, payload, ghProxyMaxAPIBytes)
	if err != nil {
		return toolErr(err.Error()), nil
	}
	if isGHAPICommandWrite(args) {
		p.invalidateHTTPCache()
		p.emitMutationRefresh(ctx, host, sessionID, "main", "", true)
	}

	var decoded any
	if !truncated && len(body) > 0 && json.Unmarshal(body, &decoded) == nil {
		return toolJSON(map[string]any{
			"status": statusCode,
			"data":   decoded,
		}), nil
	}
	res := map[string]any{
		"status": statusCode,
		"body":   string(body),
	}
	if truncated {
		res["truncated"] = true
	}
	return toolJSON(res), nil
}

// ==============================
// 私有标志解析与 PR/数值解析辅助
// ==============================

type simpleFlagSet struct {
	values map[string][]string
	bools  map[string]bool
}

func (f simpleFlagSet) get(names ...string) string {
	for _, n := range names {
		if vals := f.values[n]; len(vals) > 0 {
			return vals[len(vals)-1]
		}
	}
	return ""
}

func (f simpleFlagSet) all(names ...string) []string {
	var out []string
	for _, n := range names {
		out = append(out, f.values[n]...)
	}
	return out
}

func (f simpleFlagSet) has(names ...string) bool {
	for _, n := range names {
		if f.bools[n] {
			return true
		}
	}
	return false
}

var ghProxyBoolFlags = map[string]bool{
	"draft":           true,
	"d":               true,
	"name-only":       true,
	"approve":         true,
	"a":               true,
	"request-changes": true,
	"merge":           true,
	"squash":          true,
	"rebase":          true,
	"delete-branch":   true,
	"failed":          true,
	"prerelease":      true,
	"p":               true,
	"jobs":            true,
	"web":             true,
	"w":               true,
}

func parseSimpleFlags(args []string) ([]string, simpleFlagSet) {
	fs := simpleFlagSet{
		values: make(map[string][]string),
		bools:  make(map[string]bool),
	}
	var pos []string
	for i := 0; i < len(args); i++ {
		tok := args[i]
		if tok == "--" {
			pos = append(pos, args[i+1:]...)
			break
		}
		if !strings.HasPrefix(tok, "-") || tok == "-" {
			pos = append(pos, tok)
			continue
		}
		if strings.HasPrefix(tok, "--") {
			body := strings.TrimPrefix(tok, "--")
			if k, v, ok := strings.Cut(body, "="); ok {
				fs.values[k] = append(fs.values[k], v)
				fs.bools[k] = v != "false" && v != "0"
				continue
			}
			if ghProxyBoolFlags[body] {
				fs.bools[body] = true
				continue
			}
			if i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
				i++
				fs.values[body] = append(fs.values[body], args[i])
			} else {
				fs.bools[body] = true
			}
			continue
		}
		// 短参数 -X / -f / -L 等
		short := strings.TrimPrefix(tok, "-")
		if len(short) == 1 {
			if ghProxyBoolFlags[short] && (i+1 >= len(args) || strings.HasPrefix(args[i+1], "-")) {
				fs.bools[short] = true
				continue
			}
			if i+1 < len(args) {
				i++
				fs.values[short] = append(fs.values[short], args[i])
			} else {
				fs.bools[short] = true
			}
			continue
		}
		key := short[:1]
		val := strings.TrimPrefix(short[1:], "=")
		fs.values[key] = append(fs.values[key], val)
	}
	return pos, fs
}

func parseIntFlag(raw string, defVal, maxVal int) int {
	n, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || n <= 0 {
		return defVal
	}
	if n > maxVal {
		return maxVal
	}
	return n
}

func parsePositiveNumberArg(pos []string) int {
	for _, item := range pos {
		cleaned := strings.TrimPrefix(strings.TrimSpace(item), "#")
		if n, err := strconv.Atoi(cleaned); err == nil && n > 0 {
			return n
		}
	}
	return 0
}

func parseTypedGHField(raw string) any {
	trimmed := strings.TrimSpace(raw)
	switch trimmed {
	case "true":
		return true
	case "false":
		return false
	case "null":
		return nil
	}
	if i, err := strconv.ParseInt(trimmed, 10, 64); err == nil {
		return i
	}
	return raw
}

func (p *Plugin) resolvePRNumberOrCurrentBranch(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, pos []string) (int, resolvedRepo, error) {
	loc := pluginsdk.LocaleFromContext(ctx)
	target, err := p.resolveTargetRepo(ctx, host, owner, repo, "")
	if err != nil {
		return 0, target, err
	}
	if num := parsePositiveNumberArg(pos); num > 0 {
		return num, target, nil
	}
	if target.Branch != "" {
		if prs, pErr := p.fetchPullRequests(ctx, host, target.Owner, target.Repo, "open", 5, target.Owner+":"+target.Branch); pErr == nil && len(prs) > 0 {
			return prs[0].Number, target, nil
		}
	}
	return 0, target, errors.New(t(loc, "tools.err_invalid_pr_number", nil))
}
