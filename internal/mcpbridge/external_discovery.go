package mcpbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 外部标准 MCP 只读自动发现与安全治理（design/0087 · spec/0005）
// ==============================

const maxExternalMCPConfigBytes = 1 << 20 // 单配置文件硬上限 1 MiB

var (
	externalMCPEnvExprRegex = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}`)
	cgnatPrefix             = netip.MustParsePrefix("100.64.0.0/10")
)

// ExternalMCPDiscoveryOptions 配置只读外部标准 MCP 自动发现的目录、策略与覆写仓储。
type ExternalMCPDiscoveryOptions struct {
	HomeDir       string                                   // 可选：用户主目录（为空时回退 os.UserHomeDir）
	WorkspaceRoot string                                   // 可选：工作区根目录（非空且 AutoDiscoverWorkspace=true 时扫描 <ws>/.mcp.json）
	Settings      contracts.ResolvedMarketplaceSettings    // 已归一化的应用市场与发现策略快照
	OverrideStore contracts.ExternalDiscoveryOverrideStore // 可选：SQLite v36 外部发现审批与停用决策仓储
	EnvLookup     func(string) (string, bool)              // 可选：仅在已审批放行后展开环境变量时使用（默认 os.LookupEnv）
}

type discoveredExternalMCP struct {
	cfg                contracts.McpServerConfig
	hasInlineCreds     bool
	codexBearerEnvVar  string
	codexEnvHTTPHeader map[string]string
	codexEnvVars       []string
}

// DiscoverExternalMCPServers 按严格确定性优先级只读发现外部标准 MCP 服务器：
//  1. 工作区 `<workspace>/.mcp.json`（仅当 AutoDiscoverWorkspace == true；无论 stdio 或 http/sse 恒强制 Default-Deny + SHA-256 哈希锁，未审批前严禁 os.Getenv）
//  2. 全局 `~/.claude.json` 顶层 `mcpServers`（仅当 ClaudeCode.Enabled && ClaudeCode.Mcp）
//  3. 全局 `~/.codex/config.toml` 的 `[mcp_servers.*]` 段落（仅当 Codex.Enabled && Codex.Mcp）
//
// 返回按名称排序去重后的外部 MCP 配置（含来源生态、阴影去重列表、文件 SHA-256 与审批态）与非致命告警列表。
// 本函数严格只读，绝不修改任何外部目录文件，亦绝不向 settings.json 持久化外部凭据。
func DiscoverExternalMCPServers(ctx context.Context, opts ExternalMCPDiscoveryOptions) ([]contracts.McpServerConfig, []string) {
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil || !opts.Settings.PluginsEnabled {
		return nil, nil
	}

	var (
		warnings []string
		merged   = make([]contracts.McpServerConfig, 0, 8)
		byName   = make(map[string]int, 8)
	)

	addCandidate := func(cand discoveredExternalMCP) {
		if idx, exists := byName[cand.cfg.Name]; exists {
			appendShadowedMCPEcosystem(&merged[idx], cand.cfg.OriginEcosystem)
			return
		}
		evaluateExternalMCPApproval(ctx, &cand, opts)
		byName[cand.cfg.Name] = len(merged)
		merged = append(merged, cand.cfg)
	}

	// 1. 优先级最高：工作区 <workspace>/.mcp.json（受 AutoDiscoverWorkspace 门控，强制 Default-Deny）。
	wsRoot := strings.TrimSpace(opts.WorkspaceRoot)
	if opts.Settings.AutoDiscoverWorkspace && wsRoot != "" {
		wsItems, wsWarns := discoverWorkspaceMCPJSON(wsRoot)
		warnings = append(warnings, wsWarns...)
		for _, item := range wsItems {
			addCandidate(item)
		}
	}

	if ctx.Err() != nil {
		return nil, warnings
	}

	homeDir := strings.TrimSpace(opts.HomeDir)
	if homeDir == "" && (opts.Settings.ClaudeCode.Enabled && opts.Settings.ClaudeCode.Mcp ||
		opts.Settings.Codex.Enabled && opts.Settings.Codex.Mcp) {
		if h, err := os.UserHomeDir(); err == nil {
			homeDir = h
		}
	}

	// 2. 全局 ~/.claude.json 顶层 mcpServers。
	if homeDir != "" && opts.Settings.ClaudeCode.Enabled && opts.Settings.ClaudeCode.Mcp {
		claudeItems, claudeWarns := discoverClaudeGlobalMCPJSON(homeDir)
		warnings = append(warnings, claudeWarns...)
		for _, item := range claudeItems {
			addCandidate(item)
		}
	}

	if ctx.Err() != nil {
		return nil, warnings
	}

	// 3. 全局 ~/.codex/config.toml 的 [mcp_servers.*] 段落。
	if homeDir != "" && opts.Settings.Codex.Enabled && opts.Settings.Codex.Mcp {
		codexItems, codexWarns := discoverCodexGlobalMCPTOML(homeDir)
		warnings = append(warnings, codexWarns...)
		for _, item := range codexItems {
			addCandidate(item)
		}
	}

	sort.Slice(merged, func(i, j int) bool {
		return merged[i].Name < merged[j].Name
	})
	return merged, warnings
}

// ==============================
// 私有各生态只读发现源实现
// ==============================

func discoverWorkspaceMCPJSON(wsRoot string) ([]discoveredExternalMCP, []string) {
	raw, shaHex, exists, err := readRegularFileViaOpenRoot(wsRoot, ".mcp.json")
	if err != nil {
		return nil, []string{fmt.Sprintf("workspace .mcp.json skipped: %v", err)}
	}
	if !exists {
		return nil, nil
	}
	items, warns := parseExternalMCPJSON(
		raw,
		shaHex,
		contracts.OriginEcosystemWorkspace,
		contracts.OriginScopeWorkspace,
		true,
		"workspace .mcp.json",
	)
	for i := range items {
		items[i].cfg.OriginKey = "mcp:workspace:" + items[i].cfg.Name
	}
	return items, warns
}

func discoverClaudeGlobalMCPJSON(homeDir string) ([]discoveredExternalMCP, []string) {
	raw, shaHex, exists, err := readRegularFileViaOpenRoot(homeDir, ".claude.json")
	if err != nil {
		return nil, []string{fmt.Sprintf("claude .claude.json skipped: %v", err)}
	}
	if !exists {
		return nil, nil
	}
	items, warns := parseExternalMCPJSON(
		raw,
		shaHex,
		contracts.OriginEcosystemClaudeCode,
		contracts.OriginScopeGlobal,
		false,
		"~/.claude.json",
	)
	for i := range items {
		items[i].cfg.OriginKey = "mcp:" + contracts.OriginEcosystemClaudeCode + ":" + items[i].cfg.Name
	}
	return items, warns
}

func discoverCodexGlobalMCPTOML(homeDir string) ([]discoveredExternalMCP, []string) {
	raw, shaHex, exists, err := readRegularFileViaOpenRoot(homeDir, ".codex", "config.toml")
	if err != nil {
		return nil, []string{fmt.Sprintf("codex config.toml skipped: %v", err)}
	}
	if !exists {
		return nil, nil
	}
	items, warns := parseCodexMCPConfigTOML(raw, shaHex)
	for i := range items {
		items[i].cfg.OriginKey = "mcp:" + contracts.OriginEcosystemCodex + ":" + items[i].cfg.Name
	}
	return items, warns
}

// readRegularFileViaOpenRoot 经由 os.OpenRoot 逐层拒绝符号链接与非常规文件，安全读取有界配置文件并计算 SHA-256。
func readRegularFileViaOpenRoot(baseDir string, relSegs ...string) ([]byte, string, bool, error) {
	if strings.TrimSpace(baseDir) == "" || len(relSegs) == 0 {
		return nil, "", false, nil
	}
	absBase, err := filepath.Abs(strings.TrimSpace(baseDir))
	if err != nil {
		absBase = filepath.Clean(baseDir)
	}
	baseInfo, err := os.Lstat(absBase)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, "", false, nil
		}
		return nil, "", false, err
	}
	if baseInfo.Mode()&os.ModeSymlink != 0 || !baseInfo.IsDir() {
		return nil, "", false, fmt.Errorf("base directory %q must be a real directory (symlinks forbidden)", absBase)
	}

	curRoot, err := os.OpenRoot(absBase)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, "", false, nil
		}
		return nil, "", false, err
	}
	defer func() { _ = curRoot.Close() }()

	for _, dirSeg := range relSegs[:len(relSegs)-1] {
		dInfo, dErr := curRoot.Lstat(dirSeg)
		if dErr != nil {
			if errors.Is(dErr, os.ErrNotExist) {
				return nil, "", false, nil
			}
			return nil, "", false, dErr
		}
		if dInfo.Mode()&os.ModeSymlink != 0 || !dInfo.IsDir() {
			return nil, "", false, fmt.Errorf("directory segment %q is a symlink or not a directory", dirSeg)
		}
		nextRoot, oErr := curRoot.OpenRoot(dirSeg)
		if oErr != nil {
			return nil, "", false, oErr
		}
		_ = curRoot.Close()
		curRoot = nextRoot
	}

	fileName := relSegs[len(relSegs)-1]
	lInfo, err := curRoot.Lstat(fileName)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, "", false, nil
		}
		return nil, "", false, err
	}
	if lInfo.Mode()&os.ModeSymlink != 0 {
		return nil, "", false, fmt.Errorf("file %q is a symlink (forbidden)", fileName)
	}
	if !lInfo.Mode().IsRegular() {
		return nil, "", false, fmt.Errorf("file %q is not a regular file", fileName)
	}
	if lInfo.Size() > maxExternalMCPConfigBytes {
		return nil, "", false, fmt.Errorf("file %q exceeds %d byte limit", fileName, maxExternalMCPConfigBytes)
	}

	f, err := curRoot.Open(fileName)
	if err != nil {
		return nil, "", false, err
	}
	defer func() { _ = f.Close() }()

	fi, err := f.Stat()
	if err != nil {
		return nil, "", false, err
	}
	if !fi.Mode().IsRegular() || !os.SameFile(lInfo, fi) {
		return nil, "", false, fmt.Errorf("file %q changed during open", fileName)
	}

	raw, exceeded, err := utility.ReadLimited(f, maxExternalMCPConfigBytes)
	if err != nil {
		return nil, "", false, err
	}
	if exceeded {
		return nil, "", false, fmt.Errorf("file %q exceeds %d byte limit", fileName, maxExternalMCPConfigBytes)
	}
	return raw, utility.SHA256Hex(raw), true, nil
}

// ==============================
// 私有 JSON（.mcp.json / ~/.claude.json）解析器
// ==============================

type rawJSONMCPServer struct {
	Type              string            `json:"type"`
	Transport         string            `json:"transport"`
	Command           string            `json:"command"`
	Args              []string          `json:"args"`
	Cwd               string            `json:"cwd"`
	URL               string            `json:"url"`
	Headers           map[string]string `json:"headers"`
	Env               map[string]string `json:"env"`
	EnvVars           []string          `json:"env_vars"`
	StartupTimeoutSec int               `json:"startup_timeout_sec"`
	StartupTimeoutAlt int               `json:"startupTimeoutSec"`
	ToolTimeoutSec    int               `json:"tool_timeout_sec"`
	ToolTimeoutAlt    int               `json:"toolTimeoutSec"`
	Disabled          *bool             `json:"disabled"`
	Enabled           *bool             `json:"enabled"`
}

func parseExternalMCPJSON(
	raw []byte,
	shaHex, originEco, originScope string,
	allowTopLevelFallback bool,
	sourceLabel string,
) ([]discoveredExternalMCP, []string) {
	trimmed := bytes.TrimSpace(bytes.TrimPrefix(raw, []byte("\xef\xbb\xbf")))
	if len(trimmed) == 0 {
		return nil, nil
	}

	var top map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &top); err != nil {
		return nil, []string{fmt.Sprintf("%s parse error: %v", sourceLabel, err)}
	}

	var srvMap map[string]json.RawMessage
	if wrapped, ok := top["mcpServers"]; ok {
		wTrim := bytes.TrimSpace(wrapped)
		if len(wTrim) == 0 || bytes.Equal(wTrim, []byte("null")) {
			return nil, nil
		}
		if err := json.Unmarshal(wTrim, &srvMap); err != nil {
			return nil, []string{fmt.Sprintf("%s mcpServers parse error: %v", sourceLabel, err)}
		}
	} else if allowTopLevelFallback {
		srvMap = make(map[string]json.RawMessage, len(top))
		for k, v := range top {
			if strings.HasPrefix(k, "$") {
				continue
			}
			vTrim := bytes.TrimSpace(v)
			if len(vTrim) == 0 || vTrim[0] != '{' {
				continue
			}
			var probe struct {
				Command string `json:"command"`
				URL     string `json:"url"`
			}
			if json.Unmarshal(vTrim, &probe) == nil && (strings.TrimSpace(probe.Command) != "" || strings.TrimSpace(probe.URL) != "") {
				srvMap[k] = vTrim
			}
		}
	} else {
		return nil, nil
	}

	names := make([]string, 0, len(srvMap))
	for name := range srvMap {
		if strings.HasPrefix(name, "$") {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)

	var (
		out      []discoveredExternalMCP
		warnings []string
	)
	for _, rawName := range names {
		name := strings.TrimSpace(rawName)
		if err := ValidateServerID(name); err != nil {
			warnings = append(warnings, fmt.Sprintf("%s skipped invalid server name %q", sourceLabel, rawName))
			continue
		}
		var entry rawJSONMCPServer
		if err := json.Unmarshal(srvMap[rawName], &entry); err != nil {
			warnings = append(warnings, fmt.Sprintf("%s skipped malformed server %q: %v", sourceLabel, name, err))
			continue
		}
		if (entry.Disabled != nil && *entry.Disabled) || (entry.Enabled != nil && !*entry.Enabled) {
			continue
		}

		transport := normalizeExternalMCPTransport(entry.Type, entry.Transport, entry.Command, entry.URL)
		if transport == "" {
			warnings = append(warnings, fmt.Sprintf("%s skipped server %q: unsupported or incomplete transport", sourceLabel, name))
			continue
		}

		startupSec := entry.StartupTimeoutSec
		if startupSec <= 0 {
			startupSec = entry.StartupTimeoutAlt
		}
		toolSec := entry.ToolTimeoutSec
		if toolSec <= 0 {
			toolSec = entry.ToolTimeoutAlt
		}

		cfg := contracts.McpServerConfig{
			Name:              name,
			Transport:         transport,
			Command:           strings.TrimSpace(entry.Command),
			Args:              append([]string(nil), entry.Args...),
			Cwd:               strings.TrimSpace(entry.Cwd),
			URL:               strings.TrimSpace(entry.URL),
			Headers:           cloneNonEmptyMap(entry.Headers),
			Env:               cloneNonEmptyMap(entry.Env),
			StartupTimeoutSec: startupSec,
			ToolTimeoutSec:    toolSec,
			Enabled:           false,
			OriginKind:        "external",
			OriginEcosystem:   originEco,
			OriginScope:       originScope,
			ReadonlyExternal:  true,
			SourceSHA256:      shaHex,
		}
		cfg.SensitiveEnvKeys = extractSensitiveEnvKeys(cfg, entry.EnvVars)
		hasCreds := len(cfg.Headers) > 0 || len(cfg.Env) > 0 || len(cfg.SensitiveEnvKeys) > 0
		out = append(out, discoveredExternalMCP{
			cfg:            cfg,
			hasInlineCreds: hasCreds,
		})
	}
	return out, warnings
}

func normalizeExternalMCPTransport(rawType, rawTransport, command, rawURL string) string {
	t := strings.ToLower(strings.TrimSpace(rawType))
	if t == "" {
		t = strings.ToLower(strings.TrimSpace(rawTransport))
	}
	if t == "streamable_http" || t == "streamable-http" {
		t = "http"
	}
	if t == "" {
		if strings.TrimSpace(rawURL) != "" {
			t = "http"
		} else if strings.TrimSpace(command) != "" {
			t = "stdio"
		}
	}
	switch t {
	case "stdio":
		if strings.TrimSpace(command) == "" {
			return ""
		}
		return "stdio"
	case "http", "sse":
		if strings.TrimSpace(rawURL) == "" {
			return ""
		}
		return t
	default:
		return ""
	}
}

// ==============================
// 私有零依赖 Codex config.toml [mcp_servers.*] 子集解析器
// ==============================

type rawCodexMCPServer struct {
	name              string
	transport         string
	command           string
	args              []string
	cwd               string
	url               string
	headers           map[string]string
	env               map[string]string
	envHTTPHeaders    map[string]string
	envVars           []string
	bearerTokenEnvVar string
	startupTimeoutSec int
	toolTimeoutSec    int
	enabled           *bool
}

func parseCodexMCPConfigTOML(raw []byte, shaHex string) ([]discoveredExternalMCP, []string) {
	text := strings.TrimPrefix(string(raw), "\uFEFF")
	text = strings.ReplaceAll(text, "\r\n", "\n")
	lines := strings.Split(text, "\n")

	servers := make(map[string]*rawCodexMCPServer)
	getOrCreate := func(name string) *rawCodexMCPServer {
		if s, ok := servers[name]; ok {
			return s
		}
		s := &rawCodexMCPServer{name: name}
		servers[name] = s
		return s
	}

	var (
		inMCP       bool
		curServer   string
		curSubtable string
		warnings    []string
	)

	for i := 0; i < len(lines); i++ {
		line := strings.TrimSpace(stripTOMLComment(lines[i]))
		if line == "" {
			continue
		}

		// 数组表 [[...]] 非 mcp_servers 目标段落。
		if strings.HasPrefix(line, "[[") {
			inMCP = false
			curServer = ""
			curSubtable = ""
			continue
		}

		// 标准表头 [...]
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			headerInner := strings.TrimSpace(line[1 : len(line)-1])
			segs, ok := parseTOMLKeyPath(headerInner)
			if !ok || len(segs) < 2 || segs[0] != "mcp_servers" {
				inMCP = false
				curServer = ""
				curSubtable = ""
				continue
			}
			srvName := strings.TrimSpace(segs[1])
			if srvName == "" {
				inMCP = false
				curServer = ""
				curSubtable = ""
				continue
			}
			if len(segs) == 2 {
				inMCP = true
				curServer = srvName
				curSubtable = ""
				getOrCreate(srvName)
				continue
			}
			if len(segs) == 3 {
				sub := strings.TrimSpace(segs[2])
				if sub == "env" || sub == "headers" || sub == "http_headers" || sub == "env_http_headers" {
					inMCP = true
					curServer = srvName
					curSubtable = sub
					getOrCreate(srvName)
					continue
				}
			}
			inMCP = false
			curServer = ""
			curSubtable = ""
			continue
		}

		if !inMCP || curServer == "" {
			continue
		}

		rawKey, rawVal, ok := splitTOMLKeyValue(line)
		if !ok {
			continue
		}

		// 支持跨行数组（[...]）与跨行内联表（{...}）。
		valBuf := rawVal
		for joined := 0; joined < 256 && hasUnclosedTOMLContainer(valBuf) && i+1 < len(lines); joined++ {
			i++
			nextPart := strings.TrimSpace(stripTOMLComment(lines[i]))
			if nextPart == "" {
				continue
			}
			valBuf += " " + nextPart
		}

		keySegs, keyOK := parseTOMLKeyPath(rawKey)
		if !keyOK || len(keySegs) == 0 {
			continue
		}
		srv := getOrCreate(curServer)
		applyCodexMCPField(srv, curSubtable, keySegs, strings.TrimSpace(valBuf))
	}

	names := make([]string, 0, len(servers))
	for name := range servers {
		names = append(names, name)
	}
	sort.Strings(names)

	out := make([]discoveredExternalMCP, 0, len(names))
	for _, rawName := range names {
		srv := servers[rawName]
		if srv.enabled != nil && !*srv.enabled {
			continue
		}
		if err := ValidateServerID(rawName); err != nil {
			warnings = append(warnings, fmt.Sprintf("~/.codex/config.toml skipped invalid server name %q", rawName))
			continue
		}
		transport := normalizeExternalMCPTransport(srv.transport, "", srv.command, srv.url)
		if transport == "" {
			warnings = append(warnings, fmt.Sprintf("~/.codex/config.toml skipped server %q: unsupported or incomplete transport", rawName))
			continue
		}

		extraEnvKeys := append([]string(nil), srv.envVars...)
		if strings.TrimSpace(srv.bearerTokenEnvVar) != "" {
			extraEnvKeys = append(extraEnvKeys, strings.TrimSpace(srv.bearerTokenEnvVar))
		}
		for _, envName := range srv.envHTTPHeaders {
			if trimmed := strings.TrimSpace(envName); trimmed != "" {
				extraEnvKeys = append(extraEnvKeys, trimmed)
			}
		}

		cfg := contracts.McpServerConfig{
			Name:              rawName,
			Transport:         transport,
			Command:           strings.TrimSpace(srv.command),
			Args:              append([]string(nil), srv.args...),
			Cwd:               strings.TrimSpace(srv.cwd),
			URL:               strings.TrimSpace(srv.url),
			Headers:           cloneNonEmptyMap(srv.headers),
			Env:               cloneNonEmptyMap(srv.env),
			StartupTimeoutSec: srv.startupTimeoutSec,
			ToolTimeoutSec:    srv.toolTimeoutSec,
			Enabled:           false,
			OriginKind:        "external",
			OriginEcosystem:   contracts.OriginEcosystemCodex,
			OriginScope:       contracts.OriginScopeGlobal,
			ReadonlyExternal:  true,
			SourceSHA256:      shaHex,
		}
		cfg.SensitiveEnvKeys = extractSensitiveEnvKeys(cfg, extraEnvKeys)
		hasCreds := len(cfg.Headers) > 0 ||
			len(cfg.Env) > 0 ||
			len(cfg.SensitiveEnvKeys) > 0 ||
			strings.TrimSpace(srv.bearerTokenEnvVar) != "" ||
			len(srv.envHTTPHeaders) > 0

		out = append(out, discoveredExternalMCP{
			cfg:                cfg,
			hasInlineCreds:     hasCreds,
			codexBearerEnvVar:  strings.TrimSpace(srv.bearerTokenEnvVar),
			codexEnvHTTPHeader: cloneNonEmptyMap(srv.envHTTPHeaders),
			codexEnvVars:       append([]string(nil), srv.envVars...),
		})
	}
	return out, warnings
}

func applyCodexMCPField(srv *rawCodexMCPServer, curSubtable string, keySegs []string, rawVal string) {
	if curSubtable != "" {
		k := strings.Join(keySegs, ".")
		v, ok := parseTOMLString(rawVal)
		if !ok {
			return
		}
		switch curSubtable {
		case "env":
			if srv.env == nil {
				srv.env = make(map[string]string)
			}
			srv.env[k] = v
		case "headers", "http_headers":
			if srv.headers == nil {
				srv.headers = make(map[string]string)
			}
			srv.headers[k] = v
		case "env_http_headers":
			if srv.envHTTPHeaders == nil {
				srv.envHTTPHeaders = make(map[string]string)
			}
			srv.envHTTPHeaders[k] = v
		}
		return
	}

	if len(keySegs) == 2 {
		v, ok := parseTOMLString(rawVal)
		if !ok {
			return
		}
		switch keySegs[0] {
		case "env":
			if srv.env == nil {
				srv.env = make(map[string]string)
			}
			srv.env[keySegs[1]] = v
		case "headers", "http_headers":
			if srv.headers == nil {
				srv.headers = make(map[string]string)
			}
			srv.headers[keySegs[1]] = v
		case "env_http_headers":
			if srv.envHTTPHeaders == nil {
				srv.envHTTPHeaders = make(map[string]string)
			}
			srv.envHTTPHeaders[keySegs[1]] = v
		}
		return
	}

	if len(keySegs) != 1 {
		return
	}
	switch keySegs[0] {
	case "command":
		if v, ok := parseTOMLString(rawVal); ok {
			srv.command = v
		}
	case "args":
		if arr, ok := parseTOMLStringArray(rawVal); ok {
			srv.args = arr
		}
	case "cwd":
		if v, ok := parseTOMLString(rawVal); ok {
			srv.cwd = v
		}
	case "url":
		if v, ok := parseTOMLString(rawVal); ok {
			srv.url = v
		}
	case "type", "transport":
		if v, ok := parseTOMLString(rawVal); ok {
			srv.transport = v
		}
	case "bearer_token_env_var":
		if v, ok := parseTOMLString(rawVal); ok {
			srv.bearerTokenEnvVar = v
		}
	case "env_vars":
		if arr, ok := parseTOMLStringArray(rawVal); ok {
			srv.envVars = arr
		}
	case "env":
		if m, ok := parseTOMLInlineStringMap(rawVal); ok {
			if srv.env == nil {
				srv.env = make(map[string]string, len(m))
			}
			for k, v := range m {
				srv.env[k] = v
			}
		}
	case "headers", "http_headers":
		if m, ok := parseTOMLInlineStringMap(rawVal); ok {
			if srv.headers == nil {
				srv.headers = make(map[string]string, len(m))
			}
			for k, v := range m {
				srv.headers[k] = v
			}
		}
	case "env_http_headers":
		if m, ok := parseTOMLInlineStringMap(rawVal); ok {
			if srv.envHTTPHeaders == nil {
				srv.envHTTPHeaders = make(map[string]string, len(m))
			}
			for k, v := range m {
				srv.envHTTPHeaders[k] = v
			}
		}
	case "startup_timeout_sec":
		if n, ok := parseTOMLInt(rawVal); ok {
			srv.startupTimeoutSec = n
		}
	case "tool_timeout_sec":
		if n, ok := parseTOMLInt(rawVal); ok {
			srv.toolTimeoutSec = n
		}
	case "enabled":
		if b, ok := parseTOMLBool(rawVal); ok {
			srv.enabled = &b
		}
	}
}

func stripTOMLComment(line string) string {
	var inDouble, inSingle, escaped bool
	for i := 0; i < len(line); i++ {
		ch := line[i]
		if inDouble {
			if escaped {
				escaped = false
				continue
			}
			if ch == '\\' {
				escaped = true
				continue
			}
			if ch == '"' {
				inDouble = false
			}
			continue
		}
		if inSingle {
			if ch == '\'' {
				inSingle = false
			}
			continue
		}
		switch ch {
		case '"':
			inDouble = true
		case '\'':
			inSingle = true
		case '#':
			return line[:i]
		}
	}
	return line
}

func splitTOMLKeyValue(line string) (string, string, bool) {
	var inDouble, inSingle, escaped bool
	for i := 0; i < len(line); i++ {
		ch := line[i]
		if inDouble {
			if escaped {
				escaped = false
				continue
			}
			if ch == '\\' {
				escaped = true
				continue
			}
			if ch == '"' {
				inDouble = false
			}
			continue
		}
		if inSingle {
			if ch == '\'' {
				inSingle = false
			}
			continue
		}
		switch ch {
		case '"':
			inDouble = true
		case '\'':
			inSingle = true
		case '=':
			return strings.TrimSpace(line[:i]), strings.TrimSpace(line[i+1:]), true
		}
	}
	return "", "", false
}

func hasUnclosedTOMLContainer(s string) bool {
	var (
		inDouble, inSingle, escaped bool
		bracketDepth, braceDepth    int
	)
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if inDouble {
			if escaped {
				escaped = false
				continue
			}
			if ch == '\\' {
				escaped = true
				continue
			}
			if ch == '"' {
				inDouble = false
			}
			continue
		}
		if inSingle {
			if ch == '\'' {
				inSingle = false
			}
			continue
		}
		switch ch {
		case '"':
			inDouble = true
		case '\'':
			inSingle = true
		case '[':
			bracketDepth++
		case ']':
			if bracketDepth > 0 {
				bracketDepth--
			}
		case '{':
			braceDepth++
		case '}':
			if braceDepth > 0 {
				braceDepth--
			}
		}
	}
	return bracketDepth > 0 || braceDepth > 0
}

func parseTOMLKeyPath(raw string) ([]string, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, false
	}
	var segs []string
	for len(s) > 0 {
		s = strings.TrimSpace(s)
		if s == "" {
			return nil, false
		}
		var seg string
		switch s[0] {
		case '"':
			end := findTOMLQuotedEnd(s, '"', true)
			if end < 0 {
				return nil, false
			}
			unq, err := strconv.Unquote(s[:end+1])
			if err != nil {
				return nil, false
			}
			seg = unq
			s = strings.TrimSpace(s[end+1:])
		case '\'':
			end := findTOMLQuotedEnd(s, '\'', false)
			if end < 0 {
				return nil, false
			}
			seg = s[1:end]
			s = strings.TrimSpace(s[end+1:])
		default:
			dot := strings.IndexByte(s, '.')
			if dot < 0 {
				seg = strings.TrimSpace(s)
				s = ""
			} else {
				seg = strings.TrimSpace(s[:dot])
				s = strings.TrimSpace(s[dot:])
			}
			if seg == "" {
				return nil, false
			}
		}
		segs = append(segs, seg)
		if len(s) == 0 {
			break
		}
		if s[0] != '.' {
			return nil, false
		}
		s = strings.TrimSpace(s[1:])
		if s == "" {
			return nil, false
		}
	}
	return segs, len(segs) > 0
}

func findTOMLQuotedEnd(s string, quote byte, allowEscape bool) int {
	escaped := false
	for i := 1; i < len(s); i++ {
		ch := s[i]
		if allowEscape && escaped {
			escaped = false
			continue
		}
		if allowEscape && ch == '\\' {
			escaped = true
			continue
		}
		if ch == quote {
			return i
		}
	}
	return -1
}

func parseTOMLString(raw string) (string, bool) {
	s := strings.TrimSpace(raw)
	if len(s) < 2 {
		return "", false
	}
	if s[0] == '"' && s[len(s)-1] == '"' {
		unq, err := strconv.Unquote(s)
		if err != nil {
			return "", false
		}
		return unq, true
	}
	if s[0] == '\'' && s[len(s)-1] == '\'' {
		if strings.ContainsRune(s[1:len(s)-1], '\'') {
			return "", false
		}
		return s[1 : len(s)-1], true
	}
	return "", false
}

func parseTOMLBool(raw string) (bool, bool) {
	switch strings.TrimSpace(raw) {
	case "true":
		return true, true
	case "false":
		return false, true
	default:
		return false, false
	}
}

func parseTOMLInt(raw string) (int, bool) {
	cleaned := strings.ReplaceAll(strings.TrimSpace(raw), "_", "")
	if cleaned == "" {
		return 0, false
	}
	if n, err := strconv.Atoi(cleaned); err == nil {
		return n, true
	}
	if f, err := strconv.ParseFloat(cleaned, 64); err == nil {
		return int(f), true
	}
	return 0, false
}

func parseTOMLStringArray(raw string) ([]string, bool) {
	s := strings.TrimSpace(raw)
	if len(s) < 2 || s[0] != '[' || s[len(s)-1] != ']' {
		return nil, false
	}
	inner := strings.TrimSpace(s[1 : len(s)-1])
	if inner == "" {
		return []string{}, true
	}
	parts := splitTOMLTopLevelCSV(inner)
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		item := strings.TrimSpace(p)
		if item == "" {
			continue
		}
		val, ok := parseTOMLString(item)
		if !ok {
			return nil, false
		}
		out = append(out, val)
	}
	return out, true
}

func parseTOMLInlineStringMap(raw string) (map[string]string, bool) {
	s := strings.TrimSpace(raw)
	if len(s) < 2 || s[0] != '{' || s[len(s)-1] != '}' {
		return nil, false
	}
	inner := strings.TrimSpace(s[1 : len(s)-1])
	if inner == "" {
		return map[string]string{}, true
	}
	parts := splitTOMLTopLevelCSV(inner)
	out := make(map[string]string, len(parts))
	for _, p := range parts {
		item := strings.TrimSpace(p)
		if item == "" {
			continue
		}
		kRaw, vRaw, ok := splitTOMLKeyValue(item)
		if !ok {
			return nil, false
		}
		keySegs, kOK := parseTOMLKeyPath(kRaw)
		if !kOK || len(keySegs) == 0 {
			return nil, false
		}
		val, vOK := parseTOMLString(vRaw)
		if !vOK {
			continue
		}
		out[strings.Join(keySegs, ".")] = val
	}
	return out, true
}

func splitTOMLTopLevelCSV(s string) []string {
	var (
		parts                       []string
		start                       int
		inDouble, inSingle, escaped bool
		bracketDepth, braceDepth    int
	)
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if inDouble {
			if escaped {
				escaped = false
				continue
			}
			if ch == '\\' {
				escaped = true
				continue
			}
			if ch == '"' {
				inDouble = false
			}
			continue
		}
		if inSingle {
			if ch == '\'' {
				inSingle = false
			}
			continue
		}
		switch ch {
		case '"':
			inDouble = true
		case '\'':
			inSingle = true
		case '[':
			bracketDepth++
		case ']':
			if bracketDepth > 0 {
				bracketDepth--
			}
		case '{':
			braceDepth++
		case '}':
			if braceDepth > 0 {
				braceDepth--
			}
		case ',':
			if bracketDepth == 0 && braceDepth == 0 {
				parts = append(parts, s[start:i])
				start = i + 1
			}
		}
	}
	parts = append(parts, s[start:])
	return parts
}

// ==============================
// 私有风险分级、审批状态机与凭据零泄露展开
// ==============================

func evaluateExternalMCPApproval(ctx context.Context, cand *discoveredExternalMCP, opts ExternalMCPDiscoveryOptions) {
	cfg := &cand.cfg
	ov := lookupMCPOverride(ctx, opts.OverrideStore, cfg.OriginScope, opts.WorkspaceRoot, cfg.OriginKey)

	// 用户显式停用恒为 fail-closed，优先级最高且绝不展开任何环境变量。
	if ov != nil && !ov.Enabled {
		cfg.ApprovalState = contracts.DiscoveryApprovalDisabledByUser
		cfg.Enabled = false
		return
	}

	approvedMatch := ov != nil &&
		ov.Enabled &&
		ov.Approved &&
		strings.TrimSpace(ov.SourceSHA256) != "" &&
		ov.SourceSHA256 == cfg.SourceSHA256

	// 硬安全红线（spec/0005 · Carbon P0-2）：
	// 工作区 <ws>/.mcp.json 内全部服务（无论 stdio 或 remote http/sse）恒强制 Default-Deny + SHA-256 哈希锁，
	// 未获匹配当前文件指纹的审批前绝不启用且严禁调用 os.Getenv。
	if cfg.OriginScope == contracts.OriginScopeWorkspace {
		if approvedMatch {
			cfg.ApprovalState = contracts.DiscoveryApprovalActive
			cfg.Enabled = true
			expandApprovedExternalMCPEnv(cand, opts.EnvLookup)
		} else {
			cfg.ApprovalState = contracts.DiscoveryApprovalNeedsApproval
			cfg.Enabled = false
		}
		return
	}

	// 全局外部 MCP（~/.claude.json / ~/.codex/config.toml）按风险分级裁决。
	if isHighRiskGlobalMCP(*cfg, cand.hasInlineCreds) {
		if approvedMatch {
			cfg.ApprovalState = contracts.DiscoveryApprovalActive
			cfg.Enabled = true
			expandApprovedExternalMCPEnv(cand, opts.EnvLookup)
		} else {
			cfg.ApprovalState = contracts.DiscoveryApprovalNeedsApproval
			cfg.Enabled = false
		}
		return
	}

	// 纯公网 HTTPS 且无内联凭据的远端只读 MCP 归为安全级。
	if !opts.Settings.AutoUseGlobal {
		if approvedMatch {
			cfg.ApprovalState = contracts.DiscoveryApprovalActive
			cfg.Enabled = true
			expandApprovedExternalMCPEnv(cand, opts.EnvLookup)
		} else {
			cfg.ApprovalState = contracts.DiscoveryApprovalDiscovered
			cfg.Enabled = false
		}
		return
	}
	if opts.Settings.DiscoveryTrustMode == contracts.DiscoveryTrustModeManualAll {
		if approvedMatch {
			cfg.ApprovalState = contracts.DiscoveryApprovalActive
			cfg.Enabled = true
			expandApprovedExternalMCPEnv(cand, opts.EnvLookup)
		} else {
			cfg.ApprovalState = contracts.DiscoveryApprovalNeedsApproval
			cfg.Enabled = false
		}
		return
	}

	cfg.ApprovalState = contracts.DiscoveryApprovalActive
	cfg.Enabled = true
	expandApprovedExternalMCPEnv(cand, opts.EnvLookup)
}

func isHighRiskGlobalMCP(cfg contracts.McpServerConfig, hasInlineCreds bool) bool {
	transport := strings.ToLower(strings.TrimSpace(cfg.Transport))
	if transport == "" || transport == "stdio" {
		return true
	}
	if hasInlineCreds || len(cfg.Headers) > 0 || len(cfg.Env) > 0 || len(cfg.SensitiveEnvKeys) > 0 {
		return true
	}

	u, err := url.Parse(strings.TrimSpace(cfg.URL))
	if err != nil || u == nil {
		return true
	}
	if !strings.EqualFold(u.Scheme, "https") {
		return true
	}
	if u.User != nil {
		return true
	}
	if hasSensitiveQueryParam(u.Query()) {
		return true
	}

	host := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(u.Hostname()), "."))
	if host == "" {
		return true
	}
	if host == "localhost" ||
		strings.HasSuffix(host, ".localhost") ||
		strings.HasSuffix(host, ".local") ||
		strings.HasSuffix(host, ".internal") ||
		strings.HasSuffix(host, ".lan") {
		return true
	}
	if ip, ipErr := netip.ParseAddr(host); ipErr == nil {
		ip = ip.Unmap()
		if ip.IsLoopback() ||
			ip.IsPrivate() ||
			ip.IsLinkLocalUnicast() ||
			ip.IsLinkLocalMulticast() ||
			ip.IsUnspecified() ||
			ip.IsMulticast() ||
			cgnatPrefix.Contains(ip) {
			return true
		}
		return false
	}
	// 无点单标签主机名（如 intranet / mcp-host）一律视为潜在内网高风险地址。
	if !strings.Contains(host, ".") {
		return true
	}
	return false
}

func hasSensitiveQueryParam(q url.Values) bool {
	for rawKey := range q {
		k := strings.ToLower(strings.TrimSpace(rawKey))
		if strings.Contains(k, "token") ||
			strings.Contains(k, "secret") ||
			strings.Contains(k, "password") ||
			strings.Contains(k, "passwd") ||
			strings.Contains(k, "auth") ||
			k == "key" ||
			k == "api_key" ||
			k == "apikey" {
			return true
		}
	}
	return false
}

func lookupMCPOverride(
	ctx context.Context,
	store contracts.ExternalDiscoveryOverrideStore,
	originScope, wsRoot, originKey string,
) *contracts.ExternalDiscoveryOverride {
	if store == nil || strings.TrimSpace(originKey) == "" {
		return nil
	}
	if originScope != contracts.OriginScopeWorkspace {
		ov, err := store.GetExternalDiscoveryOverride(ctx, "", originKey)
		if err != nil {
			return nil
		}
		return ov
	}

	cleanWS := filepath.Clean(strings.TrimSpace(wsRoot))
	if cleanWS == "" || cleanWS == "." {
		return nil
	}
	if ov, err := store.GetExternalDiscoveryOverride(ctx, cleanWS, originKey); err == nil && ov != nil {
		return ov
	}
	if evalWS, err := filepath.EvalSymlinks(cleanWS); err == nil {
		evalClean := filepath.Clean(evalWS)
		if evalClean != cleanWS {
			if ov, oErr := store.GetExternalDiscoveryOverride(ctx, evalClean, originKey); oErr == nil && ov != nil {
				return ov
			}
		}
	}
	return nil
}

// extractSensitiveEnvKeys 从外部 MCP 配置的全部命令、参数、URL、请求头与环境变量中只读提取 ${VAR} 键名，
// 绝不调用 os.Getenv。
func extractSensitiveEnvKeys(cfg contracts.McpServerConfig, extraKeys []string) []string {
	seen := make(map[string]struct{})
	addKey := func(k string) {
		trimmed := strings.TrimSpace(k)
		if trimmed == "" {
			return
		}
		seen[trimmed] = struct{}{}
	}
	scanStr := func(s string) {
		for _, m := range externalMCPEnvExprRegex.FindAllStringSubmatch(s, -1) {
			if len(m) >= 2 {
				addKey(m[1])
			}
		}
	}

	scanStr(cfg.Command)
	for _, a := range cfg.Args {
		scanStr(a)
	}
	scanStr(cfg.Cwd)
	scanStr(cfg.URL)
	for _, v := range cfg.Headers {
		scanStr(v)
	}
	for _, v := range cfg.Env {
		scanStr(v)
	}
	for _, k := range extraKeys {
		addKey(k)
	}
	if len(seen) == 0 {
		return nil
	}
	keys := make([]string, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// expandApprovedExternalMCPEnv 仅在外部 MCP 已被明确审批且 Enabled == true 后，在内存态按需展开 ${VAR} 与 Codex 环境变量引用；
// 展开结果仅留存内存供 ExternalMCPPool 建连使用，绝不写回 settings.json。
func expandApprovedExternalMCPEnv(cand *discoveredExternalMCP, lookup func(string) (string, bool)) {
	if cand == nil || !cand.cfg.Enabled {
		return
	}
	if len(cand.cfg.SensitiveEnvKeys) == 0 &&
		cand.codexBearerEnvVar == "" &&
		len(cand.codexEnvHTTPHeader) == 0 &&
		len(cand.codexEnvVars) == 0 {
		return
	}
	if lookup == nil {
		lookup = os.LookupEnv
	}

	expand := func(s string) string {
		if !strings.Contains(s, "${") {
			return s
		}
		return externalMCPEnvExprRegex.ReplaceAllStringFunc(s, func(expr string) string {
			m := externalMCPEnvExprRegex.FindStringSubmatch(expr)
			if len(m) < 2 {
				return expr
			}
			val, ok := lookup(m[1])
			if ok && val != "" {
				return val
			}
			if strings.Contains(expr, ":-") && len(m) >= 3 {
				return m[2]
			}
			return val
		})
	}

	cfg := &cand.cfg
	cfg.Command = expand(cfg.Command)
	for i := range cfg.Args {
		cfg.Args[i] = expand(cfg.Args[i])
	}
	cfg.Cwd = expand(cfg.Cwd)
	cfg.URL = expand(cfg.URL)
	for k, v := range cfg.Headers {
		cfg.Headers[k] = expand(v)
	}
	for k, v := range cfg.Env {
		cfg.Env[k] = expand(v)
	}

	if cand.codexBearerEnvVar != "" {
		if tok, ok := lookup(cand.codexBearerEnvVar); ok && strings.TrimSpace(tok) != "" {
			if cfg.Headers == nil {
				cfg.Headers = make(map[string]string)
			}
			if _, exists := cfg.Headers["Authorization"]; !exists {
				cfg.Headers["Authorization"] = "Bearer " + strings.TrimSpace(tok)
			}
		}
	}
	for headerName, envName := range cand.codexEnvHTTPHeader {
		if val, ok := lookup(strings.TrimSpace(envName)); ok && strings.TrimSpace(val) != "" {
			if cfg.Headers == nil {
				cfg.Headers = make(map[string]string)
			}
			cfg.Headers[headerName] = strings.TrimSpace(val)
		}
	}
	for _, envName := range cand.codexEnvVars {
		trimmed := strings.TrimSpace(envName)
		if trimmed == "" {
			continue
		}
		if val, ok := lookup(trimmed); ok {
			if cfg.Env == nil {
				cfg.Env = make(map[string]string)
			}
			if _, exists := cfg.Env[trimmed]; !exists {
				cfg.Env[trimmed] = val
			}
		}
	}
}

func appendShadowedMCPEcosystem(winner *contracts.McpServerConfig, shadowedEco string) {
	if winner == nil {
		return
	}
	eco := strings.TrimSpace(shadowedEco)
	if eco == "" || eco == winner.OriginEcosystem {
		return
	}
	for _, existing := range winner.ShadowedEcosystems {
		if existing == eco {
			return
		}
	}
	winner.ShadowedEcosystems = append(winner.ShadowedEcosystems, eco)
}

func cloneNonEmptyMap(src map[string]string) map[string]string {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string]string, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}
