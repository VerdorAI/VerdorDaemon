package plugin

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 导出宿主机 gh CLI 登录态受控读取接口与默认实现（BUG 0193）
// ==============================

const (
	ghCLIPluginID               = "verdor-github"
	ghCLISecretKey              = "github_token"
	ghCLIDisabledSettingKey     = "gh_cli_disabled"
	ghCLIDisabledAuthMethodMark = "gh_cli_disabled"
	ghCLIHostSettingKey         = "github_host"
	ghCLIDefaultHost            = "github.com"
	ghCLICacheTTL               = 30 * time.Second
	ghCLIMaxHostsFileBytes      = 256 * 1024
	ghCLICommandTimeout         = 3 * time.Second
	ghCLIMaxCommandOutputBytes  = 8 * 1024
)

// GHCLIAuthSnapshot 描述从宿主机已登录 `gh` CLI 探测到的脱敏账号元信息与访问令牌。
// 令牌仅在内存中按次透传给已获 `secret:github_token` + `auth:account` 授权的插件调用，严禁写入日志。
type GHCLIAuthSnapshot struct {
	Available bool
	Host      string
	Login     string
	Token     string
	Scopes    []string
}

// GHCLIAuthProvider 抽象宿主机 `gh` CLI 登录态的只读探测能力。
// 仅由 Daemon 宿主层（internal/plugin）持有，绝不向外部插件暴露任意进程执行能力。
type GHCLIAuthProvider interface {
	Resolve(ctx context.Context, ghHost string) GHCLIAuthSnapshot
	Invalidate()
}

type cachedGHCLISnapshot struct {
	snap      GHCLIAuthSnapshot
	fetchedAt time.Time
}

type ghCLIInflightCall struct {
	done chan struct{}
	snap GHCLIAuthSnapshot
}

// SystemGHCLIAuthProvider 跨平台读取宿主机已登录的 `gh` CLI 凭据（兼容 `~/.config/gh/hosts.yml`
// 与现代 macOS Keychain / Windows Credential Manager / Linux Keyring 托管的 `gh auth token`）。
type SystemGHCLIAuthProvider struct {
	homeDir string

	mu       sync.Mutex
	cache    map[string]cachedGHCLISnapshot
	inflight map[string]*ghCLIInflightCall
}

// NewSystemGHCLIAuthProvider 构造绑定宿主机主目录的 [SystemGHCLIAuthProvider]。
func NewSystemGHCLIAuthProvider(homeDir string) *SystemGHCLIAuthProvider {
	return &SystemGHCLIAuthProvider{
		homeDir:  strings.TrimSpace(homeDir),
		cache:    make(map[string]cachedGHCLISnapshot),
		inflight: make(map[string]*ghCLIInflightCall),
	}
}

// Invalidate 清空内存中的 `gh` 登录态探测缓存，使下次查询立即重测宿主机状态。
func (p *SystemGHCLIAuthProvider) Invalidate() {
	if p == nil {
		return
	}
	p.mu.Lock()
	clear(p.cache)
	p.mu.Unlock()
}

// Resolve 探测宿主机 `gh` 是否已在目标 ghHost（默认 `github.com`）完成登录，并返回脱敏元信息与可用令牌。
// 仅对已登录的正结果做 30s 缓存（未登录态不长期负缓存，终端刚执行 `gh auth login` 后即可感知），
// 并按 host 做并发 singleflight 合并以防冷启动拉起子进程风暴。
func (p *SystemGHCLIAuthProvider) Resolve(ctx context.Context, ghHost string) GHCLIAuthSnapshot {
	if p == nil {
		return GHCLIAuthSnapshot{}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	host := normalizeGHCLIHost(ghHost)
	now := time.Now()

	p.mu.Lock()
	if ent, ok := p.cache[host]; ok && ent.snap.Available && now.Sub(ent.fetchedAt) < ghCLICacheTTL {
		p.mu.Unlock()
		return cloneGHCLISnapshot(ent.snap)
	}
	if call, ok := p.inflight[host]; ok {
		p.mu.Unlock()
		select {
		case <-call.done:
			return cloneGHCLISnapshot(call.snap)
		case <-ctx.Done():
			return GHCLIAuthSnapshot{Host: host}
		}
	}
	call := &ghCLIInflightCall{done: make(chan struct{})}
	if p.inflight == nil {
		p.inflight = make(map[string]*ghCLIInflightCall)
	}
	p.inflight[host] = call
	p.mu.Unlock()

	// 为共享 singleflight 探测构造独立上限超时上下文，避免单个请求取消拖垮同 host 等待者，同时支持当前调用方按 ctx 退出。
	probeCtx, cancel := context.WithTimeout(context.Background(), ghCLICommandTimeout*2+time.Second)
	go func() {
		defer cancel()
		snap := p.probeHost(probeCtx, host)
		call.snap = cloneGHCLISnapshot(snap)

		p.mu.Lock()
		delete(p.inflight, host)
		if snap.Available && strings.TrimSpace(snap.Token) != "" {
			if p.cache == nil {
				p.cache = make(map[string]cachedGHCLISnapshot)
			}
			p.cache[host] = cachedGHCLISnapshot{
				snap:      cloneGHCLISnapshot(snap),
				fetchedAt: time.Now(),
			}
		} else {
			delete(p.cache, host)
		}
		p.mu.Unlock()
		close(call.done)
	}()

	select {
	case <-call.done:
		return cloneGHCLISnapshot(call.snap)
	case <-ctx.Done():
		return GHCLIAuthSnapshot{Host: host}
	}
}

// ==============================
// 私有 hosts.yml 解析与隐藏子进程探测逻辑
// ==============================

func (p *SystemGHCLIAuthProvider) probeHost(ctx context.Context, ghHost string) GHCLIAuthSnapshot {
	if ctx == nil {
		ctx = context.Background()
	}
	entry := readGHHostsYMLEntry(p.resolveHostsYMLPath(), ghHost)
	token := strings.TrimSpace(entry.OAuthToken)
	login := strings.TrimSpace(entry.User)
	var scopes []string

	ghBin := findGHExecutable(p.homeDir)
	if token == "" && ghBin != "" {
		token = runGHAuthToken(ctx, ghBin, ghHost, login)
	}
	if token == "" {
		return GHCLIAuthSnapshot{Host: ghHost}
	}
	if ghBin != "" && (login == "" || len(scopes) == 0) {
		statusLogin, statusScopes := runGHAuthStatus(ctx, ghBin, ghHost)
		if login == "" {
			login = statusLogin
		}
		if len(scopes) == 0 {
			scopes = statusScopes
		}
	}

	return GHCLIAuthSnapshot{
		Available: true,
		Host:      ghHost,
		Login:     login,
		Token:     token,
		Scopes:    scopes,
	}
}

func (p *SystemGHCLIAuthProvider) resolveHostsYMLPath() string {
	explicitHome := strings.TrimSpace(p.homeDir)
	osHome, _ := os.UserHomeDir()
	osHome = strings.TrimSpace(osHome)
	// 当显式注入的 homeDir 与 OS 默认主目录不同（例如测试或独立隔离实例），优先尊重注入目录而非宿主全局环境变量。
	useCustomHomeOnly := explicitHome != "" && osHome != "" && filepath.Clean(explicitHome) != filepath.Clean(osHome)

	if cfgDir := strings.TrimSpace(os.Getenv("GH_CONFIG_DIR")); cfgDir != "" && !useCustomHomeOnly {
		return filepath.Join(cfgDir, "hosts.yml")
	}
	if runtime.GOOS == "windows" && !useCustomHomeOnly {
		if appData := strings.TrimSpace(os.Getenv("APPDATA")); appData != "" {
			return filepath.Join(appData, "GitHub CLI", "hosts.yml")
		}
	}
	if xdg := strings.TrimSpace(os.Getenv("XDG_CONFIG_HOME")); xdg != "" && !useCustomHomeOnly {
		return filepath.Join(xdg, "gh", "hosts.yml")
	}
	home := explicitHome
	if home == "" {
		home = osHome
	}
	if home == "" {
		return ""
	}
	return filepath.Join(home, ".config", "gh", "hosts.yml")
}

type ghHostsYMLEntry struct {
	User       string
	OAuthToken string
}

// readGHHostsYMLEntry 从宿主机 `hosts.yml` 读取目标主机的 user 与可选明文 oauth_token，
// 严格执行目标文件及父目录链非符号链接检查与 256 KiB 上限保护。
func readGHHostsYMLEntry(path, targetHost string) ghHostsYMLEntry {
	clean := strings.TrimSpace(path)
	if clean == "" {
		return ghHostsYMLEntry{}
	}
	if !isGHConfigPathNoSymlink(clean) {
		return ghHostsYMLEntry{}
	}
	ok, err := utility.IsRegularFileNoSymlink(clean)
	if err != nil || !ok {
		return ghHostsYMLEntry{}
	}
	f, err := os.Open(clean)
	if err != nil {
		return ghHostsYMLEntry{}
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, ghCLIMaxHostsFileBytes))
	if err != nil || len(raw) == 0 {
		return ghHostsYMLEntry{}
	}
	return parseGHHostsYAML(string(raw), targetHost)
}

// isGHConfigPathNoSymlink 校验 hosts.yml 及直接承载它的配置目录（如 ~/.config/gh 与 ~/.config）不含符号链接，
// 避免攻击者通过软链目录劫持宿主读取任意文件（不阻断 macOS /var -> /private/var 系统顶层软链）。
func isGHConfigPathNoSymlink(filePath string) bool {
	abs := filepath.Clean(filePath)
	cur := abs
	for depth := 0; depth < 3; depth++ {
		st, err := os.Lstat(cur)
		if err != nil {
			return false
		}
		if st.Mode()&os.ModeSymlink != 0 {
			return false
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	return true
}

// stripYAMLInlineComment 剥离引号外以空白分隔的行尾 `#` 注释，保留单双引号内字面 `#`。
func stripYAMLInlineComment(line string) string {
	var quote byte
	escaped := false
	for i := 0; i < len(line); i++ {
		ch := line[i]
		if quote != 0 {
			if quote == '"' && ch == '\\' && !escaped {
				escaped = true
				continue
			}
			if ch == quote && !escaped {
				quote = 0
			}
			escaped = false
			continue
		}
		if ch == '"' || ch == '\'' {
			quote = ch
			continue
		}
		if ch == '#' && (i == 0 || line[i-1] == ' ' || line[i-1] == '\t') {
			return strings.TrimRight(line[:i], " \t")
		}
	}
	return line
}

// parseGHHostsYAML 以零额外依赖的缩进解析提取 gh `hosts.yml` 中目标主机的活跃 user 与 oauth_token，
// 同时兼容旧版顶层 `oauth_token` 与新版 `users.<login>.oauth_token` 多账号结构。
// 当活跃账号已明确但 `hosts.yml` 未存其明文 token（说明存放在系统钥匙串）时，绝不张冠李戴抓取其他非活跃账号令牌。
func parseGHHostsYAML(content, targetHost string) ghHostsYMLEntry {
	wantHost := normalizeGHCLIHost(targetHost)
	lines := strings.Split(strings.ReplaceAll(content, "\r\n", "\n"), "\n")

	var (
		inHostBlock  bool
		inUsersBlock bool
		hostIndent   int
		usersIndent  int
		curUser      string
		curUserInd   int
		activeUser   string
		topToken     string
		userTokens   = make(map[string]string)
	)

	for _, rawLine := range lines {
		noComment := stripYAMLInlineComment(rawLine)
		trimmed := strings.TrimSpace(noComment)
		if trimmed == "" {
			continue
		}
		indent := len(noComment) - len(strings.TrimLeft(noComment, " \t"))
		if indent == 0 && strings.HasSuffix(trimmed, ":") {
			key := unquoteYAMLToken(strings.TrimSuffix(trimmed, ":"))
			if normalizeGHCLIHost(key) == wantHost {
				inHostBlock = true
				inUsersBlock = false
				hostIndent = indent
				curUser = ""
			} else if inHostBlock {
				break
			}
			continue
		}
		if !inHostBlock || indent <= hostIndent {
			continue
		}

		if inUsersBlock && indent <= usersIndent {
			inUsersBlock = false
			curUser = ""
		}

		k, v, hasColon := strings.Cut(trimmed, ":")
		if !hasColon {
			continue
		}
		key := unquoteYAMLToken(k)
		val := unquoteYAMLToken(v)

		if !inUsersBlock {
			switch key {
			case "user":
				if val != "" {
					activeUser = val
				}
			case "oauth_token":
				if val != "" {
					topToken = val
				}
			case "users":
				if val == "" {
					inUsersBlock = true
					usersIndent = indent
					curUser = ""
				}
			}
			continue
		}

		// 在 users: 区块内部，一级子节点为账号名，其子项包含可选 oauth_token。
		if curUser == "" || indent <= curUserInd {
			if val == "" || val == "{}" {
				curUser = key
				curUserInd = indent
			}
			continue
		}
		if key == "oauth_token" && val != "" && curUser != "" {
			userTokens[curUser] = val
		}
	}

	out := ghHostsYMLEntry{
		User:       activeUser,
		OAuthToken: topToken,
	}
	if out.OAuthToken == "" && activeUser != "" {
		out.OAuthToken = userTokens[activeUser]
	}
	// 仅当 hosts.yml 未显式声明活跃 user 且 users 块中恰好只有唯一账号时，才自动回落为该账号，
	// 防止多账号切换（gh auth switch）时将非活跃账号的明文令牌错配给活跃 Keychain 账号。
	if out.User == "" && len(userTokens) == 1 {
		for u, tok := range userTokens {
			out.User = u
			if out.OAuthToken == "" {
				out.OAuthToken = tok
			}
		}
	}
	return out
}

func unquoteYAMLToken(raw string) string {
	s := strings.TrimSpace(raw)
	if len(s) >= 2 {
		if (s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'') {
			return strings.TrimSpace(s[1 : len(s)-1])
		}
	}
	return s
}

func findGHExecutable(homeDir string) string {
	if p, err := exec.LookPath("gh"); err == nil && strings.TrimSpace(p) != "" {
		return p
	}
	var candidates []string
	if runtime.GOOS == "windows" {
		if prog := strings.TrimSpace(os.Getenv("ProgramFiles")); prog != "" {
			candidates = append(candidates, filepath.Join(prog, "GitHub CLI", "gh.exe"))
		}
		if localApp := strings.TrimSpace(os.Getenv("LOCALAPPDATA")); localApp != "" {
			candidates = append(candidates, filepath.Join(localApp, "Programs", "GitHub CLI", "gh.exe"))
		}
	} else {
		candidates = append(candidates,
			"/opt/homebrew/bin/gh",
			"/usr/local/bin/gh",
			"/usr/bin/gh",
		)
		if h := strings.TrimSpace(homeDir); h != "" {
			candidates = append(candidates, filepath.Join(h, ".local", "bin", "gh"))
		}
	}
	for _, c := range candidates {
		if st, err := os.Stat(c); err == nil && !st.IsDir() {
			return c
		}
	}
	return ""
}

func buildSanitizedGHCommandEnv() []string {
	raw := os.Environ()
	env := make([]string, 0, len(raw)+2)
	for _, kv := range raw {
		k, _, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}
		upper := strings.ToUpper(strings.TrimSpace(k))
		// 剔除 Daemon 自身进程环境残留的 GH_TOKEN / GITHUB_TOKEN，确保只读取宿主机 gh 真实登录态。
		if upper == "GH_TOKEN" || upper == "GITHUB_TOKEN" || upper == "GH_PROMPT_DISABLED" || upper == "GIT_TERMINAL_PROMPT" {
			continue
		}
		env = append(env, kv)
	}
	env = append(env, "GH_PROMPT_DISABLED=1", "GIT_TERMINAL_PROMPT=0")
	return env
}

func runGHAuthToken(ctx context.Context, ghBin, ghHost, activeUser string) string {
	execToken := func(args ...string) string {
		runCtx, cancel := context.WithTimeout(ctx, ghCLICommandTimeout)
		defer cancel()
		cmd := utility.NewHiddenCommandContext(runCtx, ghBin, args...)
		cmd.Env = buildSanitizedGHCommandEnv()
		var stdout bytes.Buffer
		cmd.Stdout = &limitedBuffer{buf: &stdout, max: ghCLIMaxCommandOutputBytes}
		cmd.Stderr = io.Discard
		if err := cmd.Run(); err != nil {
			return ""
		}
		for _, line := range strings.Split(stdout.String(), "\n") {
			if tok := strings.TrimSpace(line); tok != "" {
				return tok
			}
		}
		return ""
	}
	if user := strings.TrimSpace(activeUser); user != "" && !strings.HasPrefix(user, "-") {
		if tok := execToken("auth", "token", "--hostname", ghHost, "--user", user); tok != "" {
			return tok
		}
	}
	return execToken("auth", "token", "--hostname", ghHost)
}

func runGHAuthStatus(ctx context.Context, ghBin, ghHost string) (login string, scopes []string) {
	runCtx, cancel := context.WithTimeout(ctx, ghCLICommandTimeout)
	defer cancel()
	cmd := utility.NewHiddenCommandContext(runCtx, ghBin, "auth", "status", "--hostname", ghHost)
	cmd.Env = buildSanitizedGHCommandEnv()
	var out bytes.Buffer
	lb := &limitedBuffer{buf: &out, max: ghCLIMaxCommandOutputBytes}
	cmd.Stdout = lb
	cmd.Stderr = lb
	_ = cmd.Run()
	return parseGHAuthStatusOutput(out.String())
}

// parseGHAuthStatusOutput 从 `gh auth status` 文本输出中提取脱敏账号登录名与 OAuth Scopes。
func parseGHAuthStatusOutput(output string) (login string, scopes []string) {
	for _, rawLine := range strings.Split(output, "\n") {
		line := strings.TrimSpace(rawLine)
		if login == "" {
			if idx := strings.Index(line, " account "); idx >= 0 {
				rest := strings.TrimSpace(line[idx+len(" account "):])
				fields := strings.Fields(rest)
				if len(fields) > 0 {
					cand := strings.Trim(fields[0], "(),:")
					if cand != "" {
						login = cand
					}
				}
			}
		}
		if len(scopes) == 0 {
			lower := strings.ToLower(line)
			if idx := strings.Index(lower, "token scopes:"); idx >= 0 {
				rest := strings.TrimSpace(line[idx+len("token scopes:"):])
				for _, part := range strings.Split(rest, ",") {
					sc := strings.Trim(strings.TrimSpace(part), "'\"")
					if sc != "" && !slices.Contains(scopes, sc) {
						scopes = append(scopes, sc)
					}
				}
			}
		}
	}
	return login, scopes
}

type limitedBuffer struct {
	buf *bytes.Buffer
	max int
}

// Write 实现 [io.Writer]，在不超过 max 字节上限前提下截断缓冲输出并恒返回原切片长度。
func (l *limitedBuffer) Write(p []byte) (int, error) {
	rem := l.max - l.buf.Len()
	if rem <= 0 {
		return len(p), nil
	}
	if len(p) > rem {
		_, _ = l.buf.Write(p[:rem])
		return len(p), nil
	}
	return l.buf.Write(p)
}

func normalizeGHCLIHost(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	s = strings.TrimPrefix(s, "https://")
	s = strings.TrimPrefix(s, "http://")
	if idx := strings.IndexAny(s, "/:?#"); idx >= 0 {
		s = s[:idx]
	}
	s = strings.TrimSuffix(s, ".")
	if s == "" || s == "api.github.com" || s == "www.github.com" {
		return ghCLIDefaultHost
	}
	if strings.HasPrefix(s, "-") || strings.Contains(s, "..") || len(s) > 253 {
		return ghCLIDefaultHost
	}
	for _, r := range s {
		if !((r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '.' || r == '-') {
			return ghCLIDefaultHost
		}
	}
	return s
}

func (h *HostCallbackHub) invalidateGHCLIAuthCache() {
	if h != nil && h.ghCLIAuth != nil {
		h.ghCLIAuth.Invalidate()
	}
}

func (h *HostCallbackHub) setGHCLIDisabledAuthMarker(dataDir string, disabled bool) {
	dir := strings.TrimSpace(dataDir)
	if dir == "" {
		return
	}
	h.authMu.Lock()
	defer h.authMu.Unlock()
	accounts, err := LoadPluginAuthAccounts(dir)
	if err != nil {
		return
	}
	if accounts == nil {
		accounts = make(map[string]*pluginv1.PluginAuthAccountMeta)
	}
	if disabled {
		accounts[ghCLISecretKey] = &pluginv1.PluginAuthAccountMeta{
			AuthMethod:    ghCLIDisabledAuthMethodMark,
			UpdatedUnixMs: time.Now().UnixMilli(),
		}
		_ = SavePluginAuthAccounts(dir, accounts)
		return
	}
	if existing := accounts[ghCLISecretKey]; existing != nil && strings.EqualFold(strings.TrimSpace(existing.GetAuthMethod()), ghCLIDisabledAuthMethodMark) {
		delete(accounts, ghCLISecretKey)
		_ = SavePluginAuthAccounts(dir, accounts)
	}
}

func cloneGHCLISnapshot(in GHCLIAuthSnapshot) GHCLIAuthSnapshot {
	cp := in
	if len(in.Scopes) > 0 {
		cp.Scopes = append([]string(nil), in.Scopes...)
	}
	return cp
}

// ==============================
// 宿主侧插件设置读写与 gh CLI 回落桥接辅助
// ==============================

func (h *HostCallbackHub) resolveGHCLIAuthForPlugin(ctx context.Context, auth *PluginSessionAuth, secretKey string) (GHCLIAuthSnapshot, bool) {
	if h == nil || h.ghCLIAuth == nil || auth == nil {
		return GHCLIAuthSnapshot{}, false
	}
	if auth.PluginID != ghCLIPluginID || secretKey != ghCLISecretKey {
		return GHCLIAuthSnapshot{}, false
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostSecret, "secret:"+ghCLISecretKey) ||
		!auth.hasAbilityAndPermission(pluginsdk.AbilityHostAuth, "auth:account") {
		return GHCLIAuthSnapshot{}, false
	}
	return h.resolveGHCLIAuthForDataDir(ctx, auth.DataDir)
}

func (h *HostCallbackHub) resolveGHCLIAuthForDataDir(ctx context.Context, dataDir string) (GHCLIAuthSnapshot, bool) {
	if h == nil || h.ghCLIAuth == nil {
		return GHCLIAuthSnapshot{}, false
	}
	ghHost, settingDisabled := h.readGHCLISettings(dataDir)
	authDisabled := h.isGHCLIDisabledInAuthAccounts(dataDir)
	snap := h.ghCLIAuth.Resolve(ctx, ghHost)
	return snap, settingDisabled || authDisabled
}

func (h *HostCallbackHub) isGHCLIDisabledInAuthAccounts(dataDir string) bool {
	dir := strings.TrimSpace(dataDir)
	if dir == "" {
		return false
	}
	h.authMu.Lock()
	accounts, err := LoadPluginAuthAccounts(dir)
	h.authMu.Unlock()
	if err != nil || accounts == nil {
		return false
	}
	meta := accounts[ghCLISecretKey]
	return meta != nil && strings.EqualFold(strings.TrimSpace(meta.GetAuthMethod()), ghCLIDisabledAuthMethodMark)
}

func (h *HostCallbackHub) readGHCLISettings(dataDir string) (ghHost string, disabled bool) {
	ghHost = ghCLIDefaultHost
	dir := strings.TrimSpace(dataDir)
	if dir == "" {
		return ghHost, false
	}
	h.storageMu.Lock()
	doc, err := loadPluginSettingsDoc(dir)
	h.storageMu.Unlock()
	if err != nil || doc == nil {
		return ghHost, false
	}
	if ent, ok := doc.Entries[ghCLIHostSettingKey]; ok {
		var rawHost string
		if json.Unmarshal([]byte(ent.ValueJSON), &rawHost) == nil && strings.TrimSpace(rawHost) != "" {
			ghHost = normalizeGHCLIHost(rawHost)
		}
	}
	if ent, ok := doc.Entries[ghCLIDisabledSettingKey]; ok {
		var flag bool
		if json.Unmarshal([]byte(ent.ValueJSON), &flag) == nil {
			disabled = flag
		}
	}
	return ghHost, disabled
}

func (h *HostCallbackHub) setGHCLIDisabledSetting(dataDir string, disabled bool) {
	dir := strings.TrimSpace(dataDir)
	if dir == "" {
		return
	}
	valJSON := "false"
	if disabled {
		valJSON = "true"
	}
	h.storageMu.Lock()
	defer h.storageMu.Unlock()
	doc, err := loadPluginSettingsDoc(dir)
	if err != nil || doc == nil {
		return
	}
	existing := doc.Entries[ghCLIDisabledSettingKey]
	doc.Entries[ghCLIDisabledSettingKey] = storedSettingEntry{
		ValueJSON:     valJSON,
		Revision:      existing.Revision + 1,
		UpdatedUnixMs: time.Now().UnixMilli(),
	}
	_ = savePluginSettingsDoc(dir, doc)
}

func ghCLISnapshotToAccountMeta(snap GHCLIAuthSnapshot, authMethod string) *pluginv1.PluginAuthAccountMeta {
	return &pluginv1.PluginAuthAccountMeta{
		Provider:     "github",
		Host:         snap.Host,
		AccountLogin: snap.Login,
		AuthMethod:   authMethod,
		Scopes:       append([]string(nil), snap.Scopes...),
	}
}
