package nativetool

import (
	"encoding/json"
	"net/url"
	"path"
	"regexp"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出体量上限、安全脱敏与审批读时投影（design/0093）
// ==============================

// MaxMetaProtoBytes 规定单条 ToolInvocationMeta 序列化后的硬体积上限（16 KiB）。
const MaxMetaProtoBytes = 16 * 1024

var virtualProjectionPathRe = regexp.MustCompile(
	`(?i)(?:[^\s"'` + "`" + `（(「【《,，;；:：]*[\\/])?\.verdor[^\\/\s"'` + "`" + `]*[\\/]daemon[\\/]p[\\/][a-f0-9]+(?:[\\/][^\s"'` + "`" + `）)」】》,，;；。]*)?`,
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
		if p := d.Plugin; p != nil {
			p.PluginId = truncateRunes(strings.TrimSpace(p.PluginId), 64)
			p.PluginDisplayName = truncateRunes(strings.TrimSpace(p.PluginDisplayName), 96)
			p.ToolName = truncateRunes(strings.TrimSpace(p.ToolName), 96)
		}
	}
}

func enforceByteBudget(cp *corev1.ToolInvocationMeta) {
	if proto.Size(cp) <= MaxMetaProtoBytes {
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
	}
	if proto.Size(cp) > MaxMetaProtoBytes {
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
