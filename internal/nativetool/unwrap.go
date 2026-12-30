package nativetool

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 导出跨引擎工具统一解包与入参规范化哈希
// ==============================

// UnwrappedTool 描述经统一解包器还原后的权威工具分类、规范名与真实入参 JSON。
type UnwrappedTool struct {
	Origin           corev1.ToolOrigin       // 来源边界分类
	CanonicalName    string                  // 剥离外部前缀与代理壳后的规范名
	ServerID         string                  // "verdor" | plugin_id | external MCP server_id
	Domain           corev1.NativeToolDomain // 仅 VERDOR_NATIVE 有效
	Action           string                  // 稳定短动作键
	PluginID         string                  // 仅 VERDOR_PLUGIN 有效
	PluginToolName   string                  // 仅 VERDOR_PLUGIN 有效（剥离 plugin__<id>__ 后的短名）
	UnwrappedArgs    string                  // 解包后的真实工具入参 JSON
	ReadOnly         bool                    // 是否只读无副作用（仅 VERDOR_NATIVE 有权威值）
	WasProxyWrapped  bool                    // 是否来自 call_mcp_tool / use_mcp_tool / mcp_call / use_tool 代理壳
	ProxyIncomplete  bool                    // 代理壳已命中但流式参数尚未含 ToolName
	ViaVerdorCoreMCP bool                    // 是否明确经由 verdor-core 路由或属于第一方/托管插件工具
}

// IsMCPProxyToolName 判断原始工具名是否为外置 MCP 代理调用壳（如 Antigravity 的 call_mcp_tool、Grok 的 use_tool）。
func IsMCPProxyToolName(rawToolName string) bool {
	base := stripLeadVerbAndSimpleNamespace(rawToolName)
	return base == "call_mcp_tool" || base == "use_mcp_tool" || base == "mcp_call" || base == "use_tool"
}

// Unwrap 统一解包来自 Bamboo、Claude Code、Codex、Pi、Antigravity 与通用 ACP 的异构工具调用名称及入参。
//
// 处理顺序严格固定：
//  1. 检测并穿透 `call_mcp_tool` / `use_mcp_tool` / `mcp_call` / `use_tool` 代理壳；
//  2. 剥离 `mcp__verdor-core__`、`mcp_verdor-core_`（Antigravity Eager 单下划线形态）、
//     `verdor-core/`、`verdor-core:`、`verdor-core.` 与 ACP 前导执行动词；
//  3. 查表归类为 `VERDOR_NATIVE` / `VERDOR_PLUGIN` / `EXTERNAL_MCP` / `HARNESS_BUILTIN`。
func Unwrap(rawToolName, rawInputJSON string) UnwrappedTool {
	name := strings.TrimSpace(rawToolName)
	args := strings.TrimSpace(rawInputJSON)
	if args == "" {
		args = "{}"
	}

	var (
		proxyServer string
		wasProxy    bool
	)

	if IsMCPProxyToolName(name) {
		wasProxy = true
		wrappedTool, wrappedServer, wrappedArgs := extractProxyPayload(args)
		if wrappedTool == "" {
			return UnwrappedTool{
				Origin:          corev1.ToolOrigin_TOOL_ORIGIN_HARNESS_BUILTIN,
				CanonicalName:   stripLeadVerbAndSimpleNamespace(name),
				UnwrappedArgs:   args,
				WasProxyWrapped: true,
				ProxyIncomplete: true,
			}
		}
		name = wrappedTool
		proxyServer = strings.TrimSpace(wrappedServer)
		if wrappedArgs != "" {
			args = wrappedArgs
		} else {
			args = "{}"
		}
	}

	cleaned, fromVerdorCore, externalSrv := peelTransportPrefix(name, proxyServer)

	// 1. 优先命中第一方 63 项内置目录（含历史别名）
	if spec, ok := Lookup(cleaned); ok {
		return UnwrappedTool{
			Origin:           corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
			CanonicalName:    spec.CanonicalName,
			ServerID:         "verdor",
			Domain:           spec.Domain,
			Action:           spec.Action,
			UnwrappedArgs:    args,
			ReadOnly:         spec.ReadOnly,
			WasProxyWrapped:  wasProxy,
			ViaVerdorCoreMCP: true,
		}
	}

	// 2. 命中开放插件工具 `plugin__<plugin_id>__<tool_name>`
	if pluginID, pluginTool, ok := parsePluginQualifiedName(cleaned); ok {
		return UnwrappedTool{
			Origin:           corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_PLUGIN,
			CanonicalName:    cleaned,
			ServerID:         pluginID,
			PluginID:         pluginID,
			PluginToolName:   pluginTool,
			Action:           pluginTool,
			UnwrappedArgs:    args,
			WasProxyWrapped:  wasProxy,
			ViaVerdorCoreMCP: true,
		}
	}

	// 3. 命中托管外部 MCP `mcp__<server_id>__<tool>` 或非 verdor-core 的外部 MCP Server
	if srvID, toolShort, ok := parseExternalMCPQualifiedName(cleaned); ok {
		return UnwrappedTool{
			Origin:           corev1.ToolOrigin_TOOL_ORIGIN_EXTERNAL_MCP,
			CanonicalName:    cleaned,
			ServerID:         srvID,
			Action:           toolShort,
			UnwrappedArgs:    args,
			WasProxyWrapped:  wasProxy,
			ViaVerdorCoreMCP: fromVerdorCore,
		}
	}
	if externalSrv != "" {
		return UnwrappedTool{
			Origin:           corev1.ToolOrigin_TOOL_ORIGIN_EXTERNAL_MCP,
			CanonicalName:    cleaned,
			ServerID:         externalSrv,
			Action:           cleaned,
			UnwrappedArgs:    args,
			WasProxyWrapped:  wasProxy,
			ViaVerdorCoreMCP: false,
		}
	}
	if fromVerdorCore {
		// 经 verdor-core 转发但未在内置目录中命中的未知工具，按托管外部 MCP 保守归类
		return UnwrappedTool{
			Origin:           corev1.ToolOrigin_TOOL_ORIGIN_EXTERNAL_MCP,
			CanonicalName:    cleaned,
			ServerID:         "verdor-core",
			Action:           cleaned,
			UnwrappedArgs:    args,
			WasProxyWrapped:  wasProxy,
			ViaVerdorCoreMCP: true,
		}
	}

	// 4. 其余归属底层执行引擎原生工具
	return UnwrappedTool{
		Origin:          corev1.ToolOrigin_TOOL_ORIGIN_HARNESS_BUILTIN,
		CanonicalName:   cleaned,
		UnwrappedArgs:   args,
		WasProxyWrapped: wasProxy,
	}
}

// CanonicalArgsHash 计算工具入参 JSON 的规范化 SHA-256 摘要，用于双平面 L1 精确归并。
//
// 规范化规则（design/0093 §工作方式.4）：
//   - 空串、`"null"`、`"{}"` 统一归约为同一空对象摘要；
//   - 使用 `json.Decoder` + `UseNumber()` 保留大整数精度（防 `float64` 丢精度）；
//   - 递归按字典序稳定排序对象键，剔除值为 `null` 的可选对象键，并忽略根对象中
//     外部引擎注入的 UI 摘要元字段（如 Antigravity Eager MCP 工具自动追加的 `toolSummary`）。
func CanonicalArgsHash(rawJSON string) string {
	trimmed := strings.TrimSpace(rawJSON)
	if trimmed == "" || trimmed == "null" || trimmed == "{}" {
		return emptyObjectHash
	}
	dec := json.NewDecoder(strings.NewReader(trimmed))
	dec.UseNumber()
	var val any
	if err := dec.Decode(&val); err != nil {
		sum := sha256.Sum256([]byte("raw:" + trimmed))
		return hex.EncodeToString(sum[:])
	}
	if val == nil {
		return emptyObjectHash
	}
	var buf bytes.Buffer
	writeCanonicalValue(&buf, val, 0)
	if buf.String() == "{}" {
		return emptyObjectHash
	}
	sum := sha256.Sum256(buf.Bytes())
	return hex.EncodeToString(sum[:])
}

// IsEmptyArgsJSON 判断入参是否为尚未携带实质参数的占位 JSON。
func IsEmptyArgsJSON(rawJSON string) bool {
	return CanonicalArgsHash(rawJSON) == emptyObjectHash
}

// ==============================
// 私有解包与规范化编码辅助
// ==============================

var emptyObjectHash = func() string {
	sum := sha256.Sum256([]byte("{}"))
	return hex.EncodeToString(sum[:])
}()

func stripLeadVerbAndSimpleNamespace(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return ""
	}
	// 兼容 ACP 标题前导执行动词（如 "Call verdor_browser_click" / "Run call_mcp_tool"）
	if fields := strings.Fields(s); len(fields) >= 2 {
		switch strings.TrimRight(fields[0], ":;,") {
		case "call", "run", "execute", "invoke", "use":
			s = strings.TrimRight(fields[1], ":;,")
		}
	}
	if idx := strings.LastIndexAny(s, ":/"); idx >= 0 && idx+1 < len(s) {
		s = s[idx+1:]
	}
	return strings.TrimSpace(s)
}

func isVerdorCoreServerName(srv string) bool {
	s := strings.ToLower(strings.TrimSpace(srv))
	return s == "verdor-core" || strings.HasPrefix(s, "verdor-core_") || strings.HasPrefix(s, "verdor-core-")
}

func peelTransportPrefix(rawName, proxyServer string) (cleaned string, fromVerdorCore bool, externalServer string) {
	s := strings.TrimSpace(rawName)
	if s == "" {
		return "", false, ""
	}
	if proxyServer != "" {
		if isVerdorCoreServerName(proxyServer) {
			fromVerdorCore = true
		} else {
			externalServer = proxyServer
		}
	}

	// 兼容 ACP 人类标题前导动词（保留原大小写敏感段后的实际工具名）
	if fields := strings.Fields(s); len(fields) >= 2 {
		first := strings.ToLower(strings.TrimRight(fields[0], ":;,"))
		if first == "call" || first == "run" || first == "execute" || first == "invoke" || first == "use" {
			s = strings.TrimRight(fields[1], ":;,")
		}
	}

	// 去除 default_api: 等模型运行时工具前缀
	if idx := strings.IndexByte(s, ':'); idx > 0 {
		prefix := strings.ToLower(s[:idx])
		if prefix == "default_api" || prefix == "functions" {
			s = s[idx+1:]
		}
	}

	lower := strings.ToLower(s)
	// 处理 Claude / Pi 常见前缀 `mcp__verdor-core__<rest>` 或 `mcp__verdor-core_<hash>__<rest>`
	if strings.HasPrefix(lower, "mcp__") {
		rest := s[5:]
		if sep := strings.Index(rest, "__"); sep > 0 && sep+2 < len(rest) {
			srv := rest[:sep]
			tail := rest[sep+2:]
			if isVerdorCoreServerName(srv) {
				return strings.TrimSpace(tail), true, ""
			}
		}
	}

	// 处理 Antigravity Eager MCP 单下划线前缀 `mcp_verdor-core_<rest>` / `mcp_verdor-core_<hex>_<rest>` / `mcp_verdor-core-<suffix>_<rest>`
	if tail, ok := peelSingleUnderscoreVerdorCorePrefix(s, lower); ok {
		return strings.TrimSpace(tail), true, ""
	}

	// 处理 Codex `verdor-core/<tool>`、冒号 `verdor-core:<tool>`、点号 `verdor-core.<tool>` 或双下划线 `verdor-core__<tool>`
	for _, sep := range []string{"__", "/", ":", "."} {
		if idx := strings.Index(s, sep); idx > 0 && idx+len(sep) < len(s) {
			srv := s[:idx]
			tail := s[idx+len(sep):]
			if isVerdorCoreServerName(srv) {
				return strings.TrimSpace(tail), true, ""
			}
			// Codex 托管第三方服务器 `<server>/<tool>`
			if sep == "/" && externalServer == "" && !strings.ContainsAny(srv, " \t") {
				return strings.TrimSpace(tail), fromVerdorCore, strings.TrimSpace(srv)
			}
		}
	}

	return strings.TrimSpace(s), fromVerdorCore, externalServer
}

func isHexToken(s string) bool {
	if len(s) < 6 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

func peelSingleUnderscoreVerdorCorePrefix(raw, lower string) (string, bool) {
	const prefix = "mcp_verdor-core"
	if !strings.HasPrefix(lower, prefix) || len(raw) <= len(prefix)+1 {
		return "", false
	}
	after := raw[len(prefix):]
	var rest string
	switch after[0] {
	case '_':
		rest = strings.TrimPrefix(after[1:], "_")
	case '-':
		sep := strings.IndexByte(after[1:], '_')
		if sep <= 0 || sep+2 >= len(after) {
			return "", false
		}
		rest = strings.TrimPrefix(after[sep+2:], "_")
	default:
		return "", false
	}
	if rest == "" {
		return "", false
	}
	// 兼容带实例十六进制哈希后缀的形式（如 `mcp_verdor-core_6b1df96e_verdor_read_skill`）
	if !IsKnownBuiltin(rest) &&
		!strings.HasPrefix(strings.ToLower(rest), "plugin__") &&
		!strings.HasPrefix(strings.ToLower(rest), "mcp__") {
		if sep := strings.IndexByte(rest, '_'); sep > 0 && sep+1 < len(rest) && isHexToken(rest[:sep]) {
			candidate := strings.TrimPrefix(rest[sep+1:], "_")
			if candidate != "" {
				return candidate, true
			}
		}
	}
	return rest, true
}

func parsePluginQualifiedName(name string) (pluginID, toolName string, ok bool) {
	lower := strings.ToLower(name)
	if !strings.HasPrefix(lower, "plugin__") {
		return "", "", false
	}
	rest := name[len("plugin__"):]
	sep := strings.Index(rest, "__")
	if sep <= 0 || sep+2 >= len(rest) {
		return "", "", false
	}
	return strings.TrimSpace(rest[:sep]), strings.TrimSpace(rest[sep+2:]), true
}

func parseExternalMCPQualifiedName(name string) (serverID, toolName string, ok bool) {
	lower := strings.ToLower(name)
	if !strings.HasPrefix(lower, "mcp__") {
		return "", "", false
	}
	rest := name[len("mcp__"):]
	sep := strings.Index(rest, "__")
	if sep <= 0 || sep+2 >= len(rest) {
		return "", "", false
	}
	return strings.TrimSpace(rest[:sep]), strings.TrimSpace(rest[sep+2:]), true
}

func extractProxyPayload(inputJSON string) (toolName, serverName, argsJSON string) {
	trimmed := strings.TrimSpace(inputJSON)
	if trimmed == "" || !strings.HasPrefix(trimmed, "{") {
		return "", "", ""
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil {
		return "", "", ""
	}
	readStr := func(keys ...string) string {
		for _, k := range keys {
			for rawK, rawV := range obj {
				if strings.EqualFold(rawK, k) {
					var s string
					if json.Unmarshal(rawV, &s) == nil && strings.TrimSpace(s) != "" {
						return strings.TrimSpace(s)
					}
				}
			}
		}
		return ""
	}
	toolName = readStr("ToolName", "tool_name", "toolName", "name")
	serverName = readStr("ServerName", "server_name", "serverName", "server")
	for _, k := range []string{"Arguments", "arguments", "tool_input", "toolInput", "args", "input"} {
		for rawK, rawV := range obj {
			if strings.EqualFold(rawK, k) {
				var asStr string
				if json.Unmarshal(rawV, &asStr) == nil {
					argsJSON = strings.TrimSpace(asStr)
				} else {
					argsJSON = strings.TrimSpace(string(rawV))
				}
				break
			}
		}
		if argsJSON != "" {
			break
		}
	}
	return toolName, serverName, argsJSON
}

func writeCanonicalValue(buf *bytes.Buffer, v any, depth int) {
	switch tv := v.(type) {
	case nil:
		buf.WriteString("null")
	case bool:
		if tv {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
	case json.Number:
		s := strings.TrimSpace(tv.String())
		// 统一 1.0 -> 1 形式（整数浮点数等价），同时不损大整数精度
		if strings.Contains(s, ".") && !strings.ContainsAny(s, "eE") {
			trimmed := strings.TrimRight(s, "0")
			trimmed = strings.TrimSuffix(trimmed, ".")
			if trimmed != "" {
				s = trimmed
			}
		}
		buf.WriteString(s)
	case string:
		b, _ := json.Marshal(tv)
		buf.Write(b)
	case []any:
		buf.WriteByte('[')
		for i, elem := range tv {
			if i > 0 {
				buf.WriteByte(',')
			}
			writeCanonicalValue(buf, elem, depth+1)
		}
		buf.WriteByte(']')
	case map[string]any:
		keys := make([]string, 0, len(tv))
		for k, mv := range tv {
			if mv == nil {
				continue
			}
			// 忽略外部引擎（如 Antigravity Eager MCP 工具）注入顶层入参的 UI 摘要元字段，
			// 避免与 mcpbridge 实收参数计算 L1 归并哈希时产生假失配。
			if depth == 0 && k == "toolSummary" {
				continue
			}
			keys = append(keys, k)
		}
		sort.Strings(keys)
		buf.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				buf.WriteByte(',')
			}
			kb, _ := json.Marshal(k)
			buf.Write(kb)
			buf.WriteByte(':')
			writeCanonicalValue(buf, tv[k], depth+1)
		}
		buf.WriteByte('}')
	default:
		b, _ := json.Marshal(tv)
		buf.Write(b)
	}
}
