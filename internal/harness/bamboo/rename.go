package bamboo

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	bambootool "github.com/bamboo-services/bamboo-agent/tool"
)

// proposeRepoRenameTool 只能提出名称；确认凭证通过客户端通知单独送达，不进入模型上下文。
type proposeRepoRenameTool struct {
	propose func(ctx context.Context, repoID, candidate string) error
	tracker *toolTrackingBambooClient
}

// IsConcurrencySafe 实现 [bambootool.ConcurrencySafeTool]，改名建议涉及人工审批，返回 false 串行执行。
func (*proposeRepoRenameTool) IsConcurrencySafe() bool { return false }

// Info 实现 [bambootool.Tool]，返回 `propose_project_rename` 工具声明与参数 Schema。
func (*proposeRepoRenameTool) Info() bambootool.ToolInfo {
	return bambootool.ToolInfo{
		Name:        "propose_project_rename",
		Description: "仅当用户明确要求重命名当前挂载的项目时提出展示名称建议。多个项目且目标不明确时先询问用户。此操作必须由用户另行确认，不修改目录。",
		Parameters: bambootool.InputSchema{
			Type: "object", Required: []string{"repo_id"},
			Properties: map[string]bambootool.PropertyDef{
				"repo_id":      {Type: "string", Description: "当前挂载项目的项目库 ID"},
				"display_name": {Type: "string", Description: "用户明确指定的新名称；未指定时留空，由 Bamboo 根据项目资料建议"},
			},
		},
	}
}

// Execute 实现 [bambootool.Tool]，校验参数并通过回调提报项目展示名修改建议。
func (t *proposeRepoRenameTool) Execute(ctx context.Context, input json.RawMessage) (*bambootool.ToolResult, error) {
	_ = t.tracker.PopToolCallID("propose_project_rename", string(input))
	var args struct {
		RepoID      string `json:"repo_id"`
		DisplayName string `json:"display_name"`
	}
	loc := i18n.LocaleFromContext(ctx)
	if err := json.Unmarshal(input, &args); err != nil || strings.TrimSpace(args.RepoID) == "" {
		return &bambootool.ToolResult{Content: i18n.T(loc, "bamboo.rename_need_project", nil), IsError: true}, nil
	}
	if err := t.propose(ctx, strings.TrimSpace(args.RepoID), strings.TrimSpace(args.DisplayName)); err != nil {
		return &bambootool.ToolResult{Content: i18n.T(loc, "bamboo.rename_failed", nil), IsError: true}, nil
	}
	return &bambootool.ToolResult{Content: i18n.T(loc, "bamboo.rename_proposed", nil)}, nil
}
