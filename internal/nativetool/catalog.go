package nativetool

import (
	"fmt"
	"regexp"
	"sort"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 导出内建工具单一真源目录契约（64 项 + 历史别名）
// ==============================

// ToolSpec 描述单个第一方内置工具在全仓的权威元数据。
type ToolSpec struct {
	CanonicalName  string                  // 权威规范工具名（与 mcpbridge 注册名一致）
	Domain         corev1.NativeToolDomain // 强类型业务域枚举
	Action         string                  // 稳定短动作键（如 "click"、"create"、"temporary_release"）
	ReadOnly       bool                    // 是否为只读无副作用操作（供 plan 只读模式放行判权）
	LegacyNoPrefix bool                    // 是否属于既有 17 项无 verdor_ 前缀的历史兼容白名单
	BrowserAction  corev1.BrowserToolAction
	ArtifactAction corev1.ArtifactToolAction
	CommentAction  corev1.CommentToolAction
	ComputerAction corev1.ComputerToolAction
}

// 规范新增内置工具命名正则：强制 `verdor_<domain>_<action>` 蛇形小写。
var newBuiltinToolNameRe = regexp.MustCompile(`^verdor_[a-z][a-z0-9]*_[a-z][a-z0-9_]*$`)

// 历史兼容别名表（如内生 Bamboo 旧工具名 `propose_project_rename` -> `verdor_propose_project_rename`）。
var legacyToolAliases = map[string]string{
	"propose_project_rename": "verdor_propose_project_rename",
}

// AllSpecs 返回全部 64 项第一方内置工具的静态拷贝切片（按规范名升序）。
func AllSpecs() []ToolSpec {
	out := make([]ToolSpec, 0, len(catalogByName))
	for _, spec := range catalogByName {
		out = append(out, spec)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CanonicalName < out[j].CanonicalName
	})
	return out
}

// Lookup 按规范名或历史别名查询第一方内置工具规格（大小写不敏感）。
func Lookup(name string) (ToolSpec, bool) {
	key := strings.ToLower(strings.TrimSpace(name))
	if key == "" {
		return ToolSpec{}, false
	}
	if mapped, ok := legacyToolAliases[key]; ok {
		key = mapped
	}
	spec, ok := catalogByName[key]
	return spec, ok
}

// IsKnownBuiltin 返回给定规范名或别名是否属于幽篁 64 项第一方内置工具。
func IsKnownBuiltin(name string) bool {
	_, ok := Lookup(name)
	return ok
}

// IsReadOnlyBuiltin 返回给定规范名是否属于只读第一方内置工具。
func IsReadOnlyBuiltin(name string) bool {
	spec, ok := Lookup(name)
	return ok && spec.ReadOnly
}

// ValidateBuiltinRegistration 校验工具是否已登记于单一真源目录，并对非 17 项历史豁免名单的新增工具
// 强制校验 `verdor_<domain>_<action>` 命名纪律（design/0093 §验证.2）。
func ValidateBuiltinRegistration(toolName string) error {
	clean := strings.TrimSpace(toolName)
	spec, ok := Lookup(clean)
	if !ok {
		return fmt.Errorf("builtin tool %q is missing from internal/nativetool catalog", clean)
	}
	if spec.LegacyNoPrefix {
		return nil
	}
	if !newBuiltinToolNameRe.MatchString(spec.CanonicalName) {
		return fmt.Errorf("builtin tool %q violates verdor_<domain>_<action> naming rule", spec.CanonicalName)
	}
	return nil
}

// ==============================
// 私有 64 项权威内置工具静态表
// ==============================

var catalogByName = func() map[string]ToolSpec {
	entries := []ToolSpec{
		// 1. Browser Use（21 项）
		{CanonicalName: "verdor_browser_list_tabs", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_BROWSER, Action: "list_tabs", ReadOnly: true, BrowserAction: corev1.BrowserToolAction_BROWSER_TOOL_ACTION_LIST_TABS},
		{CanonicalName: "verdor_browser_open", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_BROWSER, Action: "open", BrowserAction: corev1.BrowserToolAction_BROWSER_TOOL_ACTION_OPEN},
		{CanonicalName: "verdor_browser_navigate", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_BROWSER, Action: "navigate", BrowserAction: corev1.BrowserToolAction_BROWSER_TOOL_ACTION_NAVIGATE},
		{CanonicalName: "verdor_browser_snapshot", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_BROWSER, Action: "snapshot", ReadOnly: true, BrowserAction: corev1.BrowserToolAction_BROWSER_TOOL_ACTION_SNAPSHOT},
		{CanonicalName: "verdor_browser_click", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_BROWSER, Action: "click", BrowserAction: corev1.BrowserToolAction_BROWSER_TOOL_ACTION_CLICK},
		{CanonicalName: "verdor_browser_hover", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_BROWSER, Action: "hover", BrowserAction: corev1.BrowserToolAction_BROWSER_TOOL_ACTION_HOVER},
		{CanonicalName: "verdor_browser_drag", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_BROWSER, Action: "drag", BrowserAction: corev1.BrowserToolAction_BROWSER_TOOL_ACTION_DRAG},
		{CanonicalName: "verdor_browser_fill", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_BROWSER, Action: "fill", BrowserAction: corev1.BrowserToolAction_BROWSER_TOOL_ACTION_FILL},
		{CanonicalName: "verdor_browser_select", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_BROWSER, Action: "select", BrowserAction: corev1.BrowserToolAction_BROWSER_TOOL_ACTION_SELECT},
		{CanonicalName: "verdor_browser_upload_file", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_BROWSER, Action: "upload_file", BrowserAction: corev1.BrowserToolAction_BROWSER_TOOL_ACTION_UPLOAD_FILE},
		{CanonicalName: "verdor_browser_press", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_BROWSER, Action: "press", BrowserAction: corev1.BrowserToolAction_BROWSER_TOOL_ACTION_PRESS},
		{CanonicalName: "verdor_browser_scroll", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_BROWSER, Action: "scroll", BrowserAction: corev1.BrowserToolAction_BROWSER_TOOL_ACTION_SCROLL},
		{CanonicalName: "verdor_browser_handle_dialog", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_BROWSER, Action: "handle_dialog", BrowserAction: corev1.BrowserToolAction_BROWSER_TOOL_ACTION_HANDLE_DIALOG},
		{CanonicalName: "verdor_browser_temporary_release", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_BROWSER, Action: "temporary_release", BrowserAction: corev1.BrowserToolAction_BROWSER_TOOL_ACTION_TEMPORARY_RELEASE},
		{CanonicalName: "verdor_browser_wait", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_BROWSER, Action: "wait", ReadOnly: true, BrowserAction: corev1.BrowserToolAction_BROWSER_TOOL_ACTION_WAIT},
		{CanonicalName: "verdor_browser_screenshot", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_BROWSER, Action: "screenshot", ReadOnly: true, BrowserAction: corev1.BrowserToolAction_BROWSER_TOOL_ACTION_SCREENSHOT},
		{CanonicalName: "verdor_browser_console", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_BROWSER, Action: "console", ReadOnly: true, BrowserAction: corev1.BrowserToolAction_BROWSER_TOOL_ACTION_CONSOLE},
		{CanonicalName: "verdor_browser_network", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_BROWSER, Action: "network", ReadOnly: true, BrowserAction: corev1.BrowserToolAction_BROWSER_TOOL_ACTION_NETWORK},
		{CanonicalName: "verdor_browser_close_tab", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_BROWSER, Action: "close_tab", BrowserAction: corev1.BrowserToolAction_BROWSER_TOOL_ACTION_CLOSE_TAB},
		{CanonicalName: "verdor_browser_evaluate", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_BROWSER, Action: "evaluate", BrowserAction: corev1.BrowserToolAction_BROWSER_TOOL_ACTION_EVALUATE},
		{CanonicalName: "verdor_browser_cdp_command", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_BROWSER, Action: "cdp_command", BrowserAction: corev1.BrowserToolAction_BROWSER_TOOL_ACTION_CDP_COMMAND},

		// 2. Artifact（10 项）
		{CanonicalName: "verdor_artifact_create", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_ARTIFACT, Action: "create", ArtifactAction: corev1.ArtifactToolAction_ARTIFACT_TOOL_ACTION_CREATE},
		{CanonicalName: "verdor_artifact_update", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_ARTIFACT, Action: "update", ArtifactAction: corev1.ArtifactToolAction_ARTIFACT_TOOL_ACTION_UPDATE},
		{CanonicalName: "verdor_artifact_import", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_ARTIFACT, Action: "import", ArtifactAction: corev1.ArtifactToolAction_ARTIFACT_TOOL_ACTION_IMPORT},
		{CanonicalName: "verdor_artifact_read", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_ARTIFACT, Action: "read", ReadOnly: true, ArtifactAction: corev1.ArtifactToolAction_ARTIFACT_TOOL_ACTION_READ},
		{CanonicalName: "verdor_artifact_list", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_ARTIFACT, Action: "list", ReadOnly: true, ArtifactAction: corev1.ArtifactToolAction_ARTIFACT_TOOL_ACTION_LIST},
		{CanonicalName: "verdor_artifact_delete", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_ARTIFACT, Action: "delete", ArtifactAction: corev1.ArtifactToolAction_ARTIFACT_TOOL_ACTION_DELETE},
		{CanonicalName: "verdor_artifact_versions", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_ARTIFACT, Action: "versions", ReadOnly: true, ArtifactAction: corev1.ArtifactToolAction_ARTIFACT_TOOL_ACTION_VERSIONS},
		{CanonicalName: "verdor_artifact_restore", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_ARTIFACT, Action: "restore", ArtifactAction: corev1.ArtifactToolAction_ARTIFACT_TOOL_ACTION_RESTORE},
		{CanonicalName: "verdor_artifact_list_types", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_ARTIFACT, Action: "list_types", ReadOnly: true, ArtifactAction: corev1.ArtifactToolAction_ARTIFACT_TOOL_ACTION_LIST_TYPES},
		{CanonicalName: "verdor_artifact_read_type", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_ARTIFACT, Action: "read_type", ReadOnly: true, ArtifactAction: corev1.ArtifactToolAction_ARTIFACT_TOOL_ACTION_READ_TYPE},

		// 3. Comment（3 项）
		{CanonicalName: "verdor_comment_read", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_COMMENT, Action: "read", ReadOnly: true, CommentAction: corev1.CommentToolAction_COMMENT_TOOL_ACTION_READ},
		{CanonicalName: "verdor_comment_reply", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_COMMENT, Action: "reply", CommentAction: corev1.CommentToolAction_COMMENT_TOOL_ACTION_REPLY},
		{CanonicalName: "verdor_comment_resolve", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_COMMENT, Action: "resolve", CommentAction: corev1.CommentToolAction_COMMENT_TOOL_ACTION_RESOLVE},

		// 4. Computer Use（7 项）
		{CanonicalName: "verdor_computer_status", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_COMPUTER, Action: "status", ReadOnly: true, ComputerAction: corev1.ComputerToolAction_COMPUTER_TOOL_ACTION_STATUS},
		{CanonicalName: "verdor_computer_list_windows", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_COMPUTER, Action: "list_windows", ReadOnly: true, ComputerAction: corev1.ComputerToolAction_COMPUTER_TOOL_ACTION_LIST_WINDOWS},
		{CanonicalName: "verdor_computer_select_window", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_COMPUTER, Action: "select_window", ComputerAction: corev1.ComputerToolAction_COMPUTER_TOOL_ACTION_SELECT_WINDOW},
		{CanonicalName: "verdor_computer_open_app", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_COMPUTER, Action: "open_app", ComputerAction: corev1.ComputerToolAction_COMPUTER_TOOL_ACTION_OPEN_APP},
		{CanonicalName: "verdor_computer_observe", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_COMPUTER, Action: "observe", ReadOnly: true, ComputerAction: corev1.ComputerToolAction_COMPUTER_TOOL_ACTION_OBSERVE},
		{CanonicalName: "verdor_computer_act", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_COMPUTER, Action: "act", ComputerAction: corev1.ComputerToolAction_COMPUTER_TOOL_ACTION_ACT},
		{CanonicalName: "verdor_computer_release", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_COMPUTER, Action: "release", ComputerAction: corev1.ComputerToolAction_COMPUTER_TOOL_ACTION_RELEASE},

		// 5. SubSession & 多会话编排（8 项，历史无前缀白名单）
		{CanonicalName: "spawn_subsession", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SUBSESSION, Action: "spawn", LegacyNoPrefix: true},
		{CanonicalName: "create_new_session", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SUBSESSION, Action: "create_session", LegacyNoPrefix: true},
		{CanonicalName: "list_subsessions", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SUBSESSION, Action: "list", ReadOnly: true, LegacyNoPrefix: true},
		{CanonicalName: "read_subsession", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SUBSESSION, Action: "read", ReadOnly: true, LegacyNoPrefix: true},
		{CanonicalName: "wait_subsessions", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SUBSESSION, Action: "wait", ReadOnly: true, LegacyNoPrefix: true},
		{CanonicalName: "message_subsession", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SUBSESSION, Action: "message", LegacyNoPrefix: true},
		{CanonicalName: "cancel_subsession", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SUBSESSION, Action: "cancel", LegacyNoPrefix: true},
		{CanonicalName: "list_available_providers", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SUBSESSION, Action: "list_providers", ReadOnly: true, LegacyNoPrefix: true},

		// 6. Workspace Mount（2 项）
		{CanonicalName: "verdor_list_registered_repos", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_WORKSPACE_MOUNT, Action: "list_repos", ReadOnly: true},
		{CanonicalName: "request_project_mount", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_WORKSPACE_MOUNT, Action: "request_mount", LegacyNoPrefix: true},

		// 7. Automation（7 项，历史无前缀白名单）
		{CanonicalName: "list_automations", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_AUTOMATION, Action: "list", ReadOnly: true, LegacyNoPrefix: true},
		{CanonicalName: "get_automation", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_AUTOMATION, Action: "get", ReadOnly: true, LegacyNoPrefix: true},
		{CanonicalName: "create_automation", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_AUTOMATION, Action: "create", LegacyNoPrefix: true},
		{CanonicalName: "update_automation", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_AUTOMATION, Action: "update", LegacyNoPrefix: true},
		{CanonicalName: "delete_automation", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_AUTOMATION, Action: "delete", LegacyNoPrefix: true},
		{CanonicalName: "run_automation", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_AUTOMATION, Action: "run", LegacyNoPrefix: true},
		{CanonicalName: "list_automation_runs", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_AUTOMATION, Action: "list_runs", ReadOnly: true, LegacyNoPrefix: true},

		// 8. Skill（2 项）
		{CanonicalName: "verdor_list_skills", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SKILL, Action: "list", ReadOnly: true},
		{CanonicalName: "verdor_read_skill", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SKILL, Action: "read", ReadOnly: true},

		// 9. Session Meta（3 项）
		{CanonicalName: "verdor_manage_session_tags", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SESSION_META, Action: "manage_tags"},
		{CanonicalName: "verdor_propose_project_rename", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SESSION_META, Action: "propose_rename"},
		{CanonicalName: "request_session_archive", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SESSION_META, Action: "request_archive", LegacyNoPrefix: true},

		// 10. Quick Shell 快捷终端溯源（1 项，design/0104）
		{CanonicalName: "verdor_read_shell_output", Domain: corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_QUICK_SHELL, Action: "read_output", ReadOnly: true},
	}
	m := make(map[string]ToolSpec, len(entries))
	for _, e := range entries {
		m[e.CanonicalName] = e
	}
	return m
}()
