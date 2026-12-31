package nativetool

import (
	"encoding/json"
	"net/url"
	"path"
	"regexp"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/redact"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出体量上限、安全脱敏与审批读时投影（design/0093 · design/0097）
// ==============================

// 强类型工具元数据与开放插件时间线卡片硬体量、结构与条数配额上限常量。
const (
	MaxMetaProtoBytes           = 16 * 1024 // 单条 ToolInvocationMeta 序列化后的硬体积上限（16 KiB）
	MaxCompactSduiJSONBytes     = 6 * 1024  // 紧凑只读 SDUI 折叠详情区规范 JSON 上限（6 KiB，design/0097）
	MaxCompactSduiDepth         = 3         // 紧凑只读 SDUI 节点最大递归深度（根为第 1 层）
	MaxCompactSduiNodes         = 24        // 紧凑只读 SDUI 整树最大节点总数
	MaxCompactSduiListItems     = 12        // list 原语最多保留行数
	MaxCompactSduiTableCols     = 4         // table 原语最多保留列数
	MaxCompactSduiTableRows     = 10        // table 原语最多保留行数
	MaxPluginToolBadges         = 4         // 插件时间线卡片徽标数量上限
	MaxPluginToolFields         = 6         // 插件时间线卡片键值摘要数量上限
	MaxPluginToolActions        = 3         // 插件时间线卡片受控动作按钮数量上限
	MaxPluginActionPayloadBytes = 1024      // 单个插件动作 payload_json 最大字节数
)

var (
	virtualProjectionPathRe = regexp.MustCompile(
		`(?i)(?:[^\s"'` + "`" + `（(「【《,，;；:：]*[\\/])?\.verdor[^\\/\s"'` + "`" + `]*[\\/]daemon[\\/]p[\\/][a-f0-9]+(?:[\\/][^\s"'` + "`" + `）)」】》,，;；。]*)?`,
	)
	embeddedHTTPURLRe = regexp.MustCompile(`https?://[^\s"'<>` + "`" + `）)」】》,，;；]+`)

	// allowedPluginTimelineIcons 枚举 design/0097 §3.5 规定的 23 项白名单语义图标键。
	allowedPluginTimelineIcons = map[string]struct{}{
		"puzzle":                {},
		"git-pull-request":      {},
		"git-commit":            {},
		"git-commit-horizontal": {},
		"git-branch":            {},
		"circle-dot":            {},
		"check-circle":          {},
		"alert-triangle":        {},
		"x-circle":              {},
		"search":                {},
		"file-code":             {},
		"terminal":              {},
		"globe":                 {},
		"database":              {},
		"layers":                {},
		"message-square":        {},
		"sparkles":              {},
		"shield":                {},
		"shield-check":          {},
		"play":                  {},
		"clock":                 {},
		"activity":              {},
		"external-link":         {},
	}

	// allowedCompactSduiKinds 枚举 design/0097 §2.4 规定的 10 项只读紧凑 SDUI 原语白名单。
	allowedCompactSduiKinds = map[string]struct{}{
		"stack":    {},
		"divider":  {},
		"text":     {},
		"badge":    {},
		"kv":       {},
		"stat":     {},
		"progress": {},
		"markdown": {},
		"list":     {},
		"table":    {},
	}

	// forbiddenCompactSduiPropKeys 枚举必须在紧凑只读 SDUI propsJson 中强制剥离的危险/交互/外联键（小写归一化匹配）。
	forbiddenCompactSduiPropKeys = map[string]struct{}{
		"mermaidfield":      {},
		"mermaid_field":     {},
		"datakey":           {},
		"data_key":          {},
		"actionid":          {},
		"action_id":         {},
		"actionkind":        {},
		"action_kind":       {},
		"actionpayloadjson": {},
		"action_payload_json": {},
		"statekey":          {},
		"state_key":         {},
		"visiblewhen":       {},
		"visible_when":      {},
		"disabledwhen":      {},
		"disabled_when":     {},
		"searchable":        {},
		"sortable":          {},
		"searchplaceholder": {},
		"search_placeholder": {},
		"onclick":           {},
		"onchange":          {},
		"onsubmit":          {},
	}
)

// SanitizeVirtualPath 清除任何内部虚拟项目投影路径 `~/.verdor/daemon/p/<hash>`。
func SanitizeVirtualPath(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	return virtualProjectionPathRe.ReplaceAllString(trimmed, "<workspace>")
}

// SanitizeURLSummary 清洗 URL：剔除凭据与 fragment，限制合法 http(s) 与长度上限 256 字符。
func SanitizeURLSummary(raw string) (displayHost, urlSummary string) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", ""
	}
	u, err := url.Parse(trimmed)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", ""
	}
	u.User = nil
	u.Fragment = ""
	displayHost = truncateRunes(u.Host, 128)
	urlSummary = truncateRunes(u.String(), 256)
	return displayHost, urlSummary
}

// IsAllowedPluginTimelineIcon 报告 raw 是否命中 design/0097 §3.5 规定的 23 项白名单语义图标键。
func IsAllowedPluginTimelineIcon(raw string) bool {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	if trimmed == "" {
		return false
	}
	_, ok := allowedPluginTimelineIcons[trimmed]
	return ok
}

// NormalizePluginTimelineIcon 将插件上报的语义图标键归一化至 23 项白名单集合；
// 空串保持为空（交由上层按清单默认图标或 "puzzle" 兜底），非空白未知图标键统一回落为 "puzzle"。
func NormalizePluginTimelineIcon(raw string) string {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	if trimmed == "" {
		return ""
	}
	if _, ok := allowedPluginTimelineIcons[trimmed]; ok {
		return trimmed
	}
	return "puzzle"
}

// NormalizePluginTone 将语义色阶归一化为 6 项规范角色（default | primary | muted | amber | done | destructive）；
// 空串保持为空，非空白未知值回落为 "default"。
func NormalizePluginTone(raw string) string {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	switch trimmed {
	case "", "default", "primary", "muted", "amber", "done", "destructive":
		return trimmed
	default:
		return "default"
	}
}

func normalizePluginActionTone(raw string) string {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	switch trimmed {
	case "", "default", "primary", "muted", "amber", "destructive":
		return trimmed
	case "done":
		return "primary"
	default:
		return "default"
	}
}

// SanitizePluginText 对面向人类展示的插件时间线文本执行虚拟项目路径脱敏、内嵌 URL 凭据/fragment 剥离及符文截断（design/0097）。
func SanitizePluginText(raw string, maxRunes int) string {
	cleaned := SanitizeVirtualPath(raw)
	if cleaned == "" {
		return ""
	}
	cleaned = embeddedHTTPURLRe.ReplaceAllStringFunc(cleaned, func(match string) string {
		if _, sum := SanitizeURLSummary(match); sum != "" {
			return sum
		}
		return match
	})
	return truncateRunes(cleaned, maxRunes)
}

// SanitizePluginToolDetail 对 [corev1.PluginToolDetail] 执行全字段安全清洗、白名单图标/色调归一化、
// 数组配额截断、动作载荷校验以及紧凑只读 SDUI 再次归一化，确保结果 100% 幂等且满足 design/0097 约束。
func SanitizePluginToolDetail(p *corev1.PluginToolDetail) {
	if p == nil {
		return
	}
	p.PluginId = truncateRunes(strings.TrimSpace(p.PluginId), 64)
	p.PluginDisplayName = SanitizePluginText(p.PluginDisplayName, 96)
	p.ToolName = truncateRunes(strings.TrimSpace(p.ToolName), 96)
	p.Title = SanitizePluginText(p.Title, 120)
	p.Subtitle = SanitizePluginText(p.Subtitle, 180)
	p.Icon = NormalizePluginTimelineIcon(p.Icon)
	p.Tone = NormalizePluginTone(p.Tone)

	if len(p.Badges) > 0 {
		cleanBadges := make([]*corev1.PluginToolBadge, 0, min(len(p.Badges), MaxPluginToolBadges))
		for _, b := range p.Badges {
			if b == nil {
				continue
			}
			lbl := SanitizePluginText(b.GetLabel(), 32)
			if lbl == "" {
				continue
			}
			cleanBadges = append(cleanBadges, &corev1.PluginToolBadge{
				Label: lbl,
				Tone:  NormalizePluginTone(b.GetTone()),
			})
			if len(cleanBadges) >= MaxPluginToolBadges {
				break
			}
		}
		p.Badges = cleanBadges
	}

	if len(p.Fields) > 0 {
		cleanFields := make([]*corev1.PluginToolField, 0, min(len(p.Fields), MaxPluginToolFields))
		for _, f := range p.Fields {
			if f == nil {
				continue
			}
			lbl := SanitizePluginText(f.GetLabel(), 32)
			val := SanitizePluginText(f.GetValue(), 160)
			if lbl == "" && val == "" {
				continue
			}
			cleanFields = append(cleanFields, &corev1.PluginToolField{
				Label:     lbl,
				Value:     val,
				Tone:      NormalizePluginTone(f.GetTone()),
				Monospace: f.GetMonospace(),
			})
			if len(cleanFields) >= MaxPluginToolFields {
				break
			}
		}
		p.Fields = cleanFields
	}

	if len(p.Actions) > 0 {
		cleanActions := make([]*corev1.PluginToolAction, 0, min(len(p.Actions), MaxPluginToolActions))
		for _, a := range p.Actions {
			if a == nil || a.GetKind() == corev1.PluginToolActionKind_PLUGIN_TOOL_ACTION_KIND_UNSPECIFIED {
				continue
			}
			lbl := SanitizePluginText(a.GetLabel(), 32)
			if lbl == "" {
				continue
			}
			payload := sanitizeCompactJSONPayload(a.GetPayloadJson(), MaxPluginActionPayloadBytes)
			if a.GetKind() == corev1.PluginToolActionKind_PLUGIN_TOOL_ACTION_KIND_NAVIGATE_TARGET && payload == "" {
				continue
			}
			cleanActions = append(cleanActions, &corev1.PluginToolAction{
				Id:                   truncateRunes(strings.TrimSpace(a.GetId()), 48),
				Label:                lbl,
				Icon:                 NormalizePluginTimelineIcon(a.GetIcon()),
				Tone:                 normalizePluginActionTone(a.GetTone()),
				Kind:                 a.GetKind(),
				TargetId:             truncateRunes(SanitizeVirtualPath(strings.TrimSpace(a.GetTargetId())), 128),
				PayloadJson:          payload,
				RequiresConfirmation: a.GetRequiresConfirmation(),
			})
			if len(cleanActions) >= MaxPluginToolActions {
				break
			}
		}
		p.Actions = cleanActions
	}

	p.CompactSduiTitle = SanitizePluginText(p.CompactSduiTitle, 48)
	if strings.TrimSpace(p.CompactSduiJson) != "" {
		p.CompactSduiJson = resanitizeCompactTimelineSduiJSON(p.CompactSduiJson)
	} else {
		p.CompactSduiJson = ""
	}
	if p.CompactSduiJson == "" {
		p.CompactSduiTitle = ""
	}
}

// compactTimelineSduiNode 表示清洗后编码进 PluginToolDetail.compact_sdui_json 的稳定只读节点结构（design/0097 §2.4）。
// 结构上完全不包含 data_key、action_id、action_kind、action_payload_json、state_key、visible_when 等交互或取数切片字段。
type compactTimelineSduiNode struct {
	ID        string                    `json:"id,omitempty"`
	Kind      string                    `json:"kind"`
	Label     string                    `json:"label,omitempty"`
	Text      string                    `json:"text,omitempty"`
	Tone      string                    `json:"tone,omitempty"`
	Surface   string                    `json:"surface,omitempty"`
	PropsJSON string                    `json:"propsJson,omitempty"`
	Children  []compactTimelineSduiNode `json:"children,omitempty"`
}

// SanitizeCompactTimelineSdui 将南向插件返回的 [pluginv1.ViewNode] 列表按 design/0097 §2.4 严格裁剪并编码为紧凑只读 JSON：
//   - 仅放行 10 项只读白名单原语（stack 兼容映射 horizontal->row / vertical->col，kv 兼容映射 kv_list->kv）；
//   - 强制剥离 data_key / action_id / action_kind / action_payload_json / state_key / visible_when / mermaidField 等危险或交互字段；
//   - 强制执行递归深度 <= 3、整树节点总数 <= 24、list <= 12 行、table <= 4 列 × 10 行及规范 JSON <= 6 KiB 硬上限。
func SanitizeCompactTimelineSdui(nodes []*pluginv1.ViewNode) string {
	if len(nodes) == 0 {
		return ""
	}
	remaining := MaxCompactSduiNodes
	out := make([]compactTimelineSduiNode, 0, min(len(nodes), MaxCompactSduiNodes))
	for _, n := range nodes {
		if remaining <= 0 {
			break
		}
		if cleaned, ok := sanitizeCompactSduiViewNode(n, 1, &remaining); ok {
			out = append(out, cleaned)
		}
	}
	return encodeBoundedCompactSdui(out)
}

func sanitizeCompactSduiViewNode(node *pluginv1.ViewNode, depth int, remaining *int) (compactTimelineSduiNode, bool) {
	if node == nil || depth > MaxCompactSduiDepth || *remaining <= 0 {
		return compactTimelineSduiNode{}, false
	}
	kind := normalizeCompactSduiKind(node.GetKind())
	if kind == "" {
		return compactTimelineSduiNode{}, false
	}
	*remaining--

	out := compactTimelineSduiNode{
		ID:        truncateRunes(strings.TrimSpace(node.GetId()), 48),
		Kind:      kind,
		Label:     SanitizePluginText(node.GetLabel(), 120),
		Text:      SanitizePluginText(node.GetText(), 512),
		Tone:      NormalizePluginTone(node.GetTone()),
		Surface:   truncateRunes(strings.ToLower(strings.TrimSpace(node.GetSurface())), 24),
		PropsJSON: sanitizeCompactSduiProps(kind, node.GetPropsJson()),
	}

	if depth < MaxCompactSduiDepth && len(node.GetChildren()) > 0 && *remaining > 0 {
		childLimit := len(node.GetChildren())
		if kind == "list" && childLimit > MaxCompactSduiListItems {
			childLimit = MaxCompactSduiListItems
		}
		children := make([]compactTimelineSduiNode, 0, min(childLimit, *remaining))
		for _, ch := range node.GetChildren() {
			if len(children) >= childLimit || *remaining <= 0 {
				break
			}
			if cleanedChild, ok := sanitizeCompactSduiViewNode(ch, depth+1, remaining); ok {
				children = append(children, cleanedChild)
			}
		}
		if len(children) > 0 {
			out.Children = children
		}
	}
	return out, true
}

func normalizeCompactSduiKind(raw string) string {
	k := strings.ToLower(strings.TrimSpace(raw))
	switch k {
	case "kv_list":
		return "kv"
	default:
		if _, ok := allowedCompactSduiKinds[k]; ok {
			return k
		}
		return ""
	}
}

func sanitizeCompactSduiProps(kind, rawProps string) string {
	obj := parseJSONMap(rawProps)
	if len(obj) == 0 {
		if kind == "stack" {
			return `{"direction":"col"}`
		}
		return ""
	}

	cleaned := sanitizePropsMap(obj, 0)
	if cleaned == nil {
		cleaned = make(map[string]any)
	}

	switch kind {
	case "stack":
		dir := strings.ToLower(strings.TrimSpace(readStr(cleaned, "direction")))
		switch dir {
		case "horizontal", "row":
			cleaned["direction"] = "row"
		case "vertical", "col", "":
			cleaned["direction"] = "col"
		default:
			// 严禁 "grid" 或未知复杂网格布局，统一归一化为 "col"。
			cleaned["direction"] = "col"
		}
	case "list":
		if items, ok := cleaned["items"].([]any); ok {
			if len(items) > MaxCompactSduiListItems {
				cleaned["items"] = items[:MaxCompactSduiListItems]
			}
		}
	case "table":
		if cols, ok := cleaned["columns"].([]any); ok && len(cols) > MaxCompactSduiTableCols {
			cleaned["columns"] = cols[:MaxCompactSduiTableCols]
		}
		if rows, ok := cleaned["rows"].([]any); ok {
			if len(rows) > MaxCompactSduiTableRows {
				rows = rows[:MaxCompactSduiTableRows]
			}
			for i, row := range rows {
				if arr, ok := row.([]any); ok && len(arr) > MaxCompactSduiTableCols {
					rows[i] = arr[:MaxCompactSduiTableCols]
				}
			}
			cleaned["rows"] = rows
		}
	case "kv":
		for _, k := range []string{"items", "entries", "rows"} {
			if items, ok := cleaned[k].([]any); ok && len(items) > MaxCompactSduiListItems {
				cleaned[k] = items[:MaxCompactSduiListItems]
			}
		}
	case "progress":
		for _, k := range []string{"value", "percent"} {
			if v, ok := cleaned[k]; ok {
				cleaned[k] = clampProgressNumber(v)
			}
		}
	}

	if iconVal, ok := cleaned["icon"].(string); ok {
		cleaned["icon"] = NormalizePluginTimelineIcon(iconVal)
	}
	if toneVal, ok := cleaned["tone"].(string); ok {
		cleaned["tone"] = NormalizePluginTone(toneVal)
	}
	if len(cleaned) == 0 {
		return ""
	}
	b, err := json.Marshal(cleaned)
	if err != nil {
		return ""
	}
	return string(b)
}

func sanitizePropsMap(m map[string]any, depth int) map[string]any {
	if len(m) == 0 || depth > 4 {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		keyTrim := strings.TrimSpace(k)
		if keyTrim == "" {
			continue
		}
		keyLower := strings.ToLower(keyTrim)
		if _, banned := forbiddenCompactSduiPropKeys[keyLower]; banned {
			continue
		}
		if keyLower == "url" || keyLower == "href" || keyLower == "src" {
			s, ok := v.(string)
			if !ok {
				continue
			}
			_, safeURL := SanitizeURLSummary(s)
			if safeURL == "" {
				continue
			}
			out[keyTrim] = safeURL
			continue
		}
		if sanitized, ok := sanitizePropsValue(v, depth+1); ok {
			out[keyTrim] = sanitized
		}
	}
	return out
}

func sanitizePropsValue(v any, depth int) (any, bool) {
	if v == nil || depth > 5 {
		return nil, false
	}
	switch tv := v.(type) {
	case string:
		return SanitizePluginText(tv, 512), true
	case bool:
		return tv, true
	case json.Number:
		return tv, true
	case float64:
		return tv, true
	case map[string]any:
		sm := sanitizePropsMap(tv, depth)
		if len(sm) == 0 {
			return nil, false
		}
		return sm, true
	case []any:
		limit := min(len(tv), MaxCompactSduiListItems)
		arr := make([]any, 0, limit)
		for i := 0; i < limit; i++ {
			if tv[i] == nil {
				arr = append(arr, "")
				continue
			}
			if item, ok := sanitizePropsValue(tv[i], depth+1); ok {
				arr = append(arr, item)
			}
		}
		return arr, true
	default:
		return nil, false
	}
}

func clampProgressNumber(v any) float64 {
	var n float64
	switch tv := v.(type) {
	case json.Number:
		f, err := tv.Float64()
		if err != nil {
			return 0
		}
		n = f
	case float64:
		n = tv
	default:
		return 0
	}
	if n < 0 {
		return 0
	}
	if n > 100 {
		return 100
	}
	return n
}

func encodeBoundedCompactSdui(nodes []compactTimelineSduiNode) string {
	if len(nodes) == 0 {
		return ""
	}
	for len(nodes) > 0 {
		b, err := json.Marshal(nodes)
		if err != nil {
			return ""
		}
		if len(b) <= MaxCompactSduiJSONBytes {
			return string(b)
		}
		// 优先裁剪末尾根节点；若仅剩 1 个根节点且含子节点，则逐个裁剪末尾子节点直至满足 6 KiB 上限。
		if len(nodes) > 1 {
			nodes = nodes[:len(nodes)-1]
			continue
		}
		if len(nodes[0].Children) > 0 {
			nodes[0].Children = nodes[0].Children[:len(nodes[0].Children)-1]
			continue
		}
		return ""
	}
	return ""
}

func resanitizeCompactTimelineSduiJSON(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || !strings.HasPrefix(trimmed, "[") {
		return ""
	}
	dec := json.NewDecoder(strings.NewReader(trimmed))
	dec.UseNumber()
	var rawList []map[string]any
	if err := dec.Decode(&rawList); err != nil || len(rawList) == 0 {
		return ""
	}
	viewNodes := make([]*pluginv1.ViewNode, 0, len(rawList))
	for _, item := range rawList {
		if vn := mapToViewNode(item, 1); vn != nil {
			viewNodes = append(viewNodes, vn)
		}
	}
	return SanitizeCompactTimelineSdui(viewNodes)
}

func mapToViewNode(m map[string]any, depth int) *pluginv1.ViewNode {
	if len(m) == 0 || depth > MaxCompactSduiDepth+1 {
		return nil
	}
	vn := &pluginv1.ViewNode{
		Id:        readStr(m, "id"),
		Kind:      readStr(m, "kind"),
		Label:     readStr(m, "label"),
		Text:      readStr(m, "text"),
		Tone:      readStr(m, "tone"),
		Surface:   readStr(m, "surface"),
		PropsJson: readStr(m, "propsJson", "props_json"),
	}
	if rawChildren, ok := m["children"].([]any); ok && len(rawChildren) > 0 {
		for _, ch := range rawChildren {
			if cm, ok := ch.(map[string]any); ok {
				if childVN := mapToViewNode(cm, depth+1); childVN != nil {
					vn.Children = append(vn.Children, childVN)
				}
			}
		}
	}
	return vn
}

func sanitizeCompactJSONPayload(raw string, maxBytes int) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || len(trimmed) > maxBytes {
		return ""
	}
	dec := json.NewDecoder(strings.NewReader(trimmed))
	dec.UseNumber()
	var parsed any
	if err := dec.Decode(&parsed); err != nil {
		return ""
	}
	sanitized, ok := sanitizePayloadValue(parsed, 0)
	if !ok {
		return ""
	}
	out, err := json.Marshal(sanitized)
	if err != nil || len(out) > maxBytes {
		return ""
	}
	return string(out)
}

func sanitizePayloadValue(v any, depth int) (any, bool) {
	if depth > 6 {
		return nil, false
	}
	switch tv := v.(type) {
	case nil:
		return nil, true
	case string:
		return SanitizePluginText(tv, 512), true
	case bool:
		return tv, true
	case json.Number:
		return tv, true
	case float64:
		return tv, true
	case map[string]any:
		out := make(map[string]any, len(tv))
		for k, item := range tv {
			if sv, ok := sanitizePayloadValue(item, depth+1); ok {
				out[k] = sv
			}
		}
		return out, true
	case []any:
		out := make([]any, 0, len(tv))
		for _, item := range tv {
			if sv, ok := sanitizePayloadValue(item, depth+1); ok {
				out = append(out, sv)
			}
		}
		return out, true
	default:
		return nil, false
	}
}

// SanitizeAndBoundMeta 对 ToolInvocationMeta 执行全字段安全清洗（C5 脱敏、虚拟路径清洗）
// 并强制确保序列化字节数 <= MaxMetaProtoBytes（16 KiB）。
func SanitizeAndBoundMeta(meta *corev1.ToolInvocationMeta) *corev1.ToolInvocationMeta {
	if meta == nil {
		return nil
	}
	cp, ok := proto.Clone(meta).(*corev1.ToolInvocationMeta)
	if !ok || cp == nil {
		return nil
	}

	cp.CanonicalName = truncateRunes(strings.TrimSpace(cp.CanonicalName), 128)
	cp.ServerId = truncateRunes(strings.TrimSpace(cp.ServerId), 128)
	cp.NativeAction = truncateRunes(strings.TrimSpace(cp.NativeAction), 64)
	cp.NativeExecutionId = truncateRunes(strings.TrimSpace(cp.NativeExecutionId), 96)

	sanitizeDetailFields(cp)
	enforceByteBudget(cp)
	return cp
}

// IsTerminalPhase 返回给定执行阶段是否已进入不可逆终态。
func IsTerminalPhase(phase corev1.NativeToolPhase) bool {
	switch phase {
	case corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED,
		corev1.NativeToolPhase_NATIVE_TOOL_PHASE_FAILED,
		corev1.NativeToolPhase_NATIVE_TOOL_PHASE_DENIED,
		corev1.NativeToolPhase_NATIVE_TOOL_PHASE_CANCELLED:
		return true
	default:
		return false
	}
}

// IsStrictDisallowAlwaysDomain 判断该强类型工具元数据是否严禁「本会话始终允许」及参数改写
// （覆盖 Computer Use、AI 受控归档、虚拟工作区挂载与自动化写操作）。
func IsStrictDisallowAlwaysDomain(meta *corev1.ToolInvocationMeta) bool {
	if meta == nil {
		return false
	}
	switch meta.GetNativeDomain() {
	case corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_COMPUTER,
		corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_WORKSPACE_MOUNT,
		corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_AUTOMATION:
		return true
	case corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SESSION_META:
		return meta.GetNativeAction() == "request_archive"
	default:
		return false
	}
}

// BuildPreProjection 从解包后的工具调用与入参构造启动期/预备期的强类型 ToolInvocationMeta。
// 绝不透出 Computer Use 隐私载荷或 Browser 填表密文。
func BuildPreProjection(unwrapped UnwrappedTool, phase corev1.NativeToolPhase, executionID string) *corev1.ToolInvocationMeta {
	if unwrapped.Origin == corev1.ToolOrigin_TOOL_ORIGIN_UNSPECIFIED ||
		unwrapped.Origin == corev1.ToolOrigin_TOOL_ORIGIN_HARNESS_BUILTIN {
		return nil
	}
	meta := &corev1.ToolInvocationMeta{
		Origin:            unwrapped.Origin,
		CanonicalName:     unwrapped.CanonicalName,
		ServerId:          unwrapped.ServerID,
		NativeDomain:      unwrapped.Domain,
		NativeAction:      unwrapped.Action,
		NativeExecutionId: executionID,
		Phase:             phase,
	}

	args := parseJSONMap(unwrapped.UnwrappedArgs)
	switch unwrapped.Origin {
	case corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_PLUGIN:
		meta.Detail = &corev1.ToolInvocationMeta_Plugin{
			Plugin: &corev1.PluginToolDetail{
				PluginId: unwrapped.PluginID,
				ToolName: unwrapped.PluginToolName,
			},
		}
	case corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE:
		attachPreProjectionDomainDetail(meta, unwrapped, args)
	}
	return SanitizeAndBoundMeta(meta)
}

// HydratePendingApprovalMeta 依据 PendingApproval 的 ToolName 与 InputJson 确定性填充或补全 ToolMeta，
// 保证 SQLite approvals 扁平表重连读出后仍 100% 携带权威 ToolInvocationMeta（0 Schema 迁移）。
func HydratePendingApprovalMeta(pa *corev1.PendingApproval) {
	if pa == nil {
		return
	}
	if pa.ToolMeta != nil && pa.ToolMeta.GetOrigin() != corev1.ToolOrigin_TOOL_ORIGIN_UNSPECIFIED {
		pa.ToolMeta = SanitizeAndBoundMeta(pa.ToolMeta)
		return
	}
	unwrapped := Unwrap(pa.GetToolName(), pa.GetInputJson())
	meta := BuildPreProjection(unwrapped, corev1.NativeToolPhase_NATIVE_TOOL_PHASE_WAITING_APPROVAL, "")
	if meta == nil {
		return
	}
	pa.ToolMeta = meta
}

// ==============================
// 私有领域预投影与安全裁剪辅助
// ==============================

func attachPreProjectionDomainDetail(meta *corev1.ToolInvocationMeta, u UnwrappedTool, args map[string]any) {
	spec, _ := Lookup(u.CanonicalName)
	switch u.Domain {
	case corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_BROWSER:
		host, urlSum := SanitizeURLSummary(readStr(args, "url"))
		subAction := ""
		switch spec.BrowserAction {
		case corev1.BrowserToolAction_BROWSER_TOOL_ACTION_NAVIGATE:
			subAction = readStr(args, "action", "direction")
		case corev1.BrowserToolAction_BROWSER_TOOL_ACTION_SCROLL:
			subAction = readStr(args, "to", "direction")
		case corev1.BrowserToolAction_BROWSER_TOOL_ACTION_CDP_COMMAND:
			subAction = readStr(args, "method")
		}
		targetLabel := ""
		// 安全红线：fill 与 handle_dialog 严禁将输入值写入 target_label
		if spec.BrowserAction != corev1.BrowserToolAction_BROWSER_TOOL_ACTION_FILL &&
			spec.BrowserAction != corev1.BrowserToolAction_BROWSER_TOOL_ACTION_HANDLE_DIALOG {
			targetLabel = readStr(args, "key", "selector", "ref")
		}
		previewOnly := false
		if spec.BrowserAction == corev1.BrowserToolAction_BROWSER_TOOL_ACTION_OPEN {
			if ctrl, ok := args["control"].(bool); ok && !ctrl {
				previewOnly = true
			}
		}
		meta.Detail = &corev1.ToolInvocationMeta_Browser{
			Browser: &corev1.BrowserToolDetail{
				Action:        spec.BrowserAction,
				TabId:         readStr(args, "tab_id", "tabId"),
				DisplayHost:   host,
				UrlSummary:    urlSum,
				TargetLabel:   targetLabel,
				ReleaseReason: readStr(args, "reason"),
				SubAction:     subAction,
				PreviewOnly:   previewOnly,
			},
		}

	case corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_ARTIFACT:
		title := readStr(args, "title")
		if title == "" {
			if sp := readStr(args, "source_path", "sourcePath"); sp != "" {
				title = path.Base(strings.ReplaceAll(sp, "\\", "/"))
			}
		}
		meta.Detail = &corev1.ToolInvocationMeta_Artifact{
			Artifact: &corev1.ArtifactToolDetail{
				Action:              spec.ArtifactAction,
				ArtifactId:          readStr(args, "artifact_id", "artifactId"),
				Title:               title,
				TypeName:            readStr(args, "type_name", "typeName"),
				BaseVersion:         readUint64(args, "base_version", "baseVersion"),
				RestoredFromVersion: readUint64(args, "target_version", "targetVersion", "version"),
				Note:                readStr(args, "note"),
			},
		}

	case corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_COMMENT:
		artID := readStr(args, "artifact_id", "artifactId")
		targetKind := readStr(args, "target_kind", "targetKind")
		targetID := readStr(args, "target_id", "targetId")
		if targetKind == "" {
			if artID != "" {
				targetKind = "artifact"
				if targetID == "" {
					targetID = artID
				}
			} else if strings.HasPrefix(targetID, "repo:") {
				targetKind = "workspace_file"
			}
		}
		meta.Detail = &corev1.ToolInvocationMeta_Comment{
			Comment: &corev1.CommentToolDetail{
				Action:     spec.CommentAction,
				ArtifactId: artID,
				FilePath:   SanitizeVirtualPath(readStr(args, "file_path", "path")),
				ThreadId:   readStr(args, "thread_id", "threadId"),
				TargetKind: targetKind,
				TargetId:   SanitizeVirtualPath(targetID),
			},
		}

	case corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_COMPUTER:
		// 严守 C5：预投影阶段绝不读取 window_title / value / ref / 坐标，仅保留白名单动作类别
		actCat := ""
		if spec.ComputerAction == corev1.ComputerToolAction_COMPUTER_TOOL_ACTION_ACT {
			switch strings.ToLower(readStr(args, "action")) {
			case "press", "set_value", "click", "type", "key", "scroll":
				actCat = strings.ToLower(readStr(args, "action"))
			}
		}
		meta.Detail = &corev1.ToolInvocationMeta_Computer{
			Computer: &corev1.ComputerToolDetail{
				Action:      spec.ComputerAction,
				ActCategory: actCat,
				Redacted:    true,
			},
		}

	case corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SUBSESSION:
		iso := false
		if b, ok := args["isolated_worktree"].(bool); ok {
			iso = b
		}
		meta.Detail = &corev1.ToolInvocationMeta_Subsession{
			Subsession: &corev1.SubsessionToolDetail{
				Action:           u.Action,
				TargetSessionId:  readStr(args, "session_id", "subsession_id", "sub_session_id"),
				Title:            readStr(args, "title", "role", "spawn_purpose"),
				ProviderId:       readStr(args, "provider_id", "provider"),
				ModelId:          readStr(args, "model_id", "model"),
				IsolatedWorktree: iso,
				HandoverToUser:   u.Action == "create_session",
			},
		}

	case corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_WORKSPACE_MOUNT:
		action := readStr(args, "action")
		if action == "" {
			action = u.Action
		}
		var names []string
		if rawItems, ok := args["items"].([]any); ok {
			for _, it := range rawItems {
				if m, ok := it.(map[string]any); ok {
					if dn := readStr(m, "display_name", "mount_alias"); dn != "" {
						names = append(names, SanitizeVirtualPath(dn))
					}
				}
				if len(names) >= 16 {
					break
				}
			}
		}
		if len(names) == 0 {
			if dn := readStr(args, "display_name", "mount_alias"); dn != "" {
				names = append(names, SanitizeVirtualPath(dn))
			}
		}
		meta.Detail = &corev1.ToolInvocationMeta_WorkspaceMount{
			WorkspaceMount: &corev1.WorkspaceMountToolDetail{
				Action:           action,
				WorkspaceName:    readStr(args, "workspace_name", "workspaceName"),
				RepoDisplayNames: names,
				TotalItemCount:   uint32(len(names)),
				BranchSummary:    readStr(args, "create_branch", "createBranch"),
			},
		}

	case corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_AUTOMATION:
		meta.Detail = &corev1.ToolInvocationMeta_Automation{
			Automation: &corev1.AutomationToolDetail{
				Action:      u.Action,
				ScheduleId:  readStr(args, "schedule_id", "automation_id", "id"),
				Title:       readStr(args, "title", "name"),
				RunId:       readStr(args, "run_id"),
				TriggerKind: readStr(args, "trigger_kind", "trigger"),
			},
		}

	case corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SKILL:
		meta.Detail = &corev1.ToolInvocationMeta_Skill{
			Skill: &corev1.SkillToolDetail{
				Action:    u.Action,
				SkillName: readStr(args, "name", "skill_name", "id"),
			},
		}

	case corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SESSION_META:
		subAction := readStr(args, "action")
		meta.Detail = &corev1.ToolInvocationMeta_SessionMeta{
			SessionMeta: &corev1.SessionMetaToolDetail{
				Action:         u.Action,
				ProposedName:   readStr(args, "display_name", "candidate", "name"),
				WorktreeAction: readStr(args, "worktree_action", "worktreeAction"),
				SubAction:      subAction,
			},
		}

	case corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_QUICK_SHELL:
		meta.Detail = &corev1.ToolInvocationMeta_QuickShellRead{
			QuickShellRead: &corev1.QuickShellReadToolDetail{
				TaskId:    readStr(args, "task_id", "taskId"),
				StartLine: uint32(readUint64(args, "start_line", "startLine")),
				GrepQuery: readStr(args, "grep", "grep_query", "grepQuery"),
			},
		}
	}
}

func sanitizeDetailFields(cp *corev1.ToolInvocationMeta) {
	switch d := cp.Detail.(type) {
	case *corev1.ToolInvocationMeta_Browser:
		if b := d.Browser; b != nil {
			b.TabId = truncateRunes(strings.TrimSpace(b.TabId), 128)
			b.DisplayHost = truncateRunes(strings.TrimSpace(b.DisplayHost), 128)
			b.PageTitle = truncateRunes(SanitizeVirtualPath(b.PageTitle), 200)
			if b.UrlSummary != "" {
				host, sum := SanitizeURLSummary(b.UrlSummary)
				if sum != "" {
					b.UrlSummary = sum
					if b.DisplayHost == "" {
						b.DisplayHost = host
					}
				} else {
					b.UrlSummary = ""
				}
			}
			b.TargetLabel = truncateRunes(SanitizeVirtualPath(b.TargetLabel), 160)
			b.ReleaseReason = truncateRunes(SanitizeVirtualPath(b.ReleaseReason), 300)
			b.ErrorCode = truncateRunes(strings.TrimSpace(b.ErrorCode), 64)
			b.SubAction = truncateRunes(strings.TrimSpace(b.SubAction), 64)
		}
	case *corev1.ToolInvocationMeta_Artifact:
		if a := d.Artifact; a != nil {
			a.ArtifactId = truncateRunes(strings.TrimSpace(a.ArtifactId), 128)
			a.Title = truncateRunes(SanitizeVirtualPath(a.Title), 200)
			a.TypeName = truncateRunes(strings.TrimSpace(a.TypeName), 64)
			a.Note = truncateRunes(SanitizeVirtualPath(a.Note), 240)
			a.LinkedMountId = truncateRunes(strings.TrimSpace(a.LinkedMountId), 128)
			a.LinkedRelativePath = truncateRunes(SanitizeVirtualPath(a.LinkedRelativePath), 256)
		}
	case *corev1.ToolInvocationMeta_Comment:
		if c := d.Comment; c != nil {
			c.ArtifactId = truncateRunes(strings.TrimSpace(c.ArtifactId), 128)
			c.FilePath = truncateRunes(SanitizeVirtualPath(c.FilePath), 256)
			c.ThreadId = truncateRunes(strings.TrimSpace(c.ThreadId), 128)
			c.TargetKind = truncateRunes(strings.TrimSpace(c.TargetKind), 32)
			c.TargetId = truncateRunes(SanitizeVirtualPath(c.TargetId), 256)
		}
	case *corev1.ToolInvocationMeta_Computer:
		if c := d.Computer; c != nil {
			c.Redacted = true
			switch strings.ToLower(strings.TrimSpace(c.ActCategory)) {
			case "", "press", "set_value", "click", "type", "key", "scroll":
				c.ActCategory = strings.ToLower(strings.TrimSpace(c.ActCategory))
			default:
				c.ActCategory = ""
			}
			c.AppDisplayName = truncateRunes(SanitizeVirtualPath(c.AppDisplayName), 64)
			c.Delivery = truncateRunes(strings.TrimSpace(c.Delivery), 64)
		}
	case *corev1.ToolInvocationMeta_Subsession:
		if s := d.Subsession; s != nil {
			s.Action = truncateRunes(strings.TrimSpace(s.Action), 64)
			s.TargetSessionId = truncateRunes(strings.TrimSpace(s.TargetSessionId), 128)
			s.Title = truncateRunes(SanitizeVirtualPath(s.Title), 160)
			s.ProviderId = truncateRunes(strings.TrimSpace(s.ProviderId), 64)
			s.ModelId = truncateRunes(strings.TrimSpace(s.ModelId), 128)
			s.SubsessionState = truncateRunes(strings.TrimSpace(s.SubsessionState), 32)
		}
	case *corev1.ToolInvocationMeta_WorkspaceMount:
		if w := d.WorkspaceMount; w != nil {
			w.Action = truncateRunes(strings.TrimSpace(w.Action), 64)
			w.WorkspaceName = truncateRunes(SanitizeVirtualPath(w.WorkspaceName), 128)
			w.BranchSummary = truncateRunes(SanitizeVirtualPath(w.BranchSummary), 128)
			if len(w.RepoDisplayNames) > 16 {
				w.RepoDisplayNames = w.RepoDisplayNames[:16]
			}
			for i := range w.RepoDisplayNames {
				w.RepoDisplayNames[i] = truncateRunes(SanitizeVirtualPath(w.RepoDisplayNames[i]), 96)
			}
		}
	case *corev1.ToolInvocationMeta_Automation:
		if a := d.Automation; a != nil {
			a.Action = truncateRunes(strings.TrimSpace(a.Action), 64)
			a.ScheduleId = truncateRunes(strings.TrimSpace(a.ScheduleId), 128)
			a.Title = truncateRunes(SanitizeVirtualPath(a.Title), 160)
			a.RunId = truncateRunes(strings.TrimSpace(a.RunId), 128)
			a.Status = truncateRunes(strings.TrimSpace(a.Status), 32)
			a.TriggerKind = truncateRunes(strings.TrimSpace(a.TriggerKind), 32)
		}
	case *corev1.ToolInvocationMeta_Skill:
		if s := d.Skill; s != nil {
			s.Action = truncateRunes(strings.TrimSpace(s.Action), 32)
			s.SkillName = truncateRunes(strings.TrimSpace(s.SkillName), 128)
		}
	case *corev1.ToolInvocationMeta_SessionMeta:
		if s := d.SessionMeta; s != nil {
			s.Action = truncateRunes(strings.TrimSpace(s.Action), 64)
			s.ProposedName = truncateRunes(SanitizeVirtualPath(s.ProposedName), 128)
			s.WorktreeAction = truncateRunes(strings.TrimSpace(s.WorktreeAction), 64)
			s.SubAction = truncateRunes(strings.TrimSpace(s.SubAction), 32)
			if len(s.TagNames) > 16 {
				s.TagNames = s.TagNames[:16]
			}
			for i := range s.TagNames {
				s.TagNames[i] = truncateRunes(s.TagNames[i], 48)
			}
		}
	case *corev1.ToolInvocationMeta_Plugin:
		SanitizePluginToolDetail(d.Plugin)
	case *corev1.ToolInvocationMeta_QuickShellRead:
		if q := d.QuickShellRead; q != nil {
			q.TaskId = truncateRunes(strings.TrimSpace(q.TaskId), 128)
			if q.CommandSummary != "" {
				redacted, _ := redact.SanitizeSecretsWithoutEmail(q.CommandSummary)
				q.CommandSummary = truncateRunes(SanitizeVirtualPath(redacted), 160)
			}
			if q.GrepQuery != "" {
				redacted, _ := redact.SanitizeSecretsWithoutEmail(q.GrepQuery)
				q.GrepQuery = truncateRunes(SanitizeVirtualPath(redacted), 128)
			}
		}
	}
}

func enforceByteBudget(cp *corev1.ToolInvocationMeta) {
	enforceByteBudgetWithLimit(cp, MaxMetaProtoBytes)
}

func enforceByteBudgetWithLimit(cp *corev1.ToolInvocationMeta, limit int) {
	if cp == nil || limit <= 0 || proto.Size(cp) <= limit {
		return
	}
	// 极端超限时优先清空非核心展示长文本，最后兜底清空 Detail 保证永远不超过 16 KiB 硬上限。
	switch d := cp.Detail.(type) {
	case *corev1.ToolInvocationMeta_Browser:
		if d.Browser != nil {
			d.Browser.ReleaseReason = truncateRunes(d.Browser.ReleaseReason, 120)
			d.Browser.PageTitle = truncateRunes(d.Browser.PageTitle, 80)
			d.Browser.UrlSummary = ""
			d.Browser.TargetLabel = ""
		}
	case *corev1.ToolInvocationMeta_Artifact:
		if d.Artifact != nil {
			d.Artifact.Note = ""
			d.Artifact.Title = truncateRunes(d.Artifact.Title, 80)
		}
	case *corev1.ToolInvocationMeta_QuickShellRead:
		if d.QuickShellRead != nil {
			d.QuickShellRead.CommandSummary = truncateRunes(d.QuickShellRead.CommandSummary, 80)
			d.QuickShellRead.GrepQuery = truncateRunes(d.QuickShellRead.GrepQuery, 64)
		}
	case *corev1.ToolInvocationMeta_Plugin:
		if p := d.Plugin; p != nil {
			// design/0097 §3.5 四级确定性降级：
			// ① 剥离 compact_sdui_json / compact_sdui_title
			p.CompactSduiJson = ""
			p.CompactSduiTitle = ""
			if proto.Size(cp) <= limit {
				return
			}
			// ② 截断并清空 fields[] 与 badges[]
			p.Fields = nil
			p.Badges = nil
			if proto.Size(cp) <= limit {
				return
			}
			// ③ 裁剪 actions[].payload_json（NAVIGATE_TARGET 失载荷即失效须一并移除）
			if len(p.Actions) > 0 {
				kept := p.Actions[:0]
				for _, a := range p.Actions {
					if a == nil || a.GetKind() == corev1.PluginToolActionKind_PLUGIN_TOOL_ACTION_KIND_NAVIGATE_TARGET {
						continue
					}
					a.PayloadJson = ""
					kept = append(kept, a)
				}
				p.Actions = kept
			}
			if proto.Size(cp) <= limit {
				return
			}
			// ④ 仅保留核心 plugin_id / plugin_display_name / tool_name / title / subtitle
			p.Actions = nil
			p.Icon = ""
			p.Tone = ""
			if proto.Size(cp) <= limit {
				return
			}
			p.Subtitle = truncateRunes(p.Subtitle, 64)
			p.Title = truncateRunes(p.Title, 64)
		}
	}
	if proto.Size(cp) > limit {
		cp.Detail = nil
	}
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 || len(s) <= maxRunes {
		return s
	}
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	return string(runes[:maxRunes])
}

func parseJSONMap(raw string) map[string]any {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || !strings.HasPrefix(trimmed, "{") {
		return nil
	}
	dec := json.NewDecoder(strings.NewReader(trimmed))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		return nil
	}
	return m
}

func readStr(m map[string]any, keys ...string) string {
	if len(m) == 0 {
		return ""
	}
	for _, k := range keys {
		if v, ok := m[k]; ok {
			if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
				return strings.TrimSpace(s)
			}
		}
	}
	return ""
}

func readUint64(m map[string]any, keys ...string) uint64 {
	if len(m) == 0 {
		return 0
	}
	for _, k := range keys {
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		switch tv := v.(type) {
		case json.Number:
			if n, err := tv.Int64(); err == nil && n > 0 {
				return uint64(n)
			}
		case float64:
			if tv > 0 {
				return uint64(tv)
			}
		}
	}
	return 0
}
