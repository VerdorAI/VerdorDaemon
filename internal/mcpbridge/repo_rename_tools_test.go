package mcpbridge_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/mcpbridge"
)

func TestRepoRenameMCPToolVisibilityAndCallLifecycle(t *testing.T) {
	ctx := context.Background()

	availableSessions := map[string]bool{
		"sess-codex-main": true,
	}
	var (
		gotSessionID string
		gotRepoID    string
		gotSuggested string
		proposeErr   error
	)

	router := mcpbridge.NewRouter()
	if err := router.RegisterRepoRenameTools(
		func(_ context.Context, sessionID string) bool {
			return availableSessions[sessionID]
		},
		func(_ context.Context, sessionID, repoID, suggestedName string) error {
			gotSessionID = sessionID
			gotRepoID = repoID
			gotSuggested = suggestedName
			return proposeErr
		},
	); err != nil {
		t.Fatalf("RegisterRepoRenameTools: %v", err)
	}

	// 1. 不可用会话（关闭开关 / 子会话 / 无活跃挂载）在 ListTools 中不可见，且直接 CallTool 被拦截。
	hiddenDefs, err := router.ListTools(ctx, "sess-sub-or-disabled")
	if err != nil {
		t.Fatalf("ListTools hidden session: %v", err)
	}
	for _, d := range hiddenDefs {
		if d.Name == mcpbridge.ToolNameProposeProjectRename {
			t.Fatalf("tool %s must be hidden when unavailable", mcpbridge.ToolNameProposeProjectRename)
		}
	}
	if _, err := router.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess-sub-or-disabled",
		ToolName:      mcpbridge.ToolNameProposeProjectRename,
		ArgumentsJSON: `{"repo_id":"repo-1","suggested_name":"新名称"}`,
	}); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected ErrNotFound when calling unavailable tool, got %v", err)
	}

	// 2. 可用主会话在 ListTools 中暴露工具且不触发双重工具审批卡（由改名确认卡负责人工确认）。
	defs, err := router.ListTools(ctx, "sess-codex-main")
	if err != nil {
		t.Fatalf("ListTools available session: %v", err)
	}
	found := false
	for _, d := range defs {
		if d.Name == mcpbridge.ToolNameProposeProjectRename {
			found = true
			if d.RequiresApproval {
				t.Fatal("verdor_propose_project_rename should not require extra tool approval")
			}
		}
	}
	if !found {
		t.Fatalf("expected %s in ListTools for eligible session", mcpbridge.ToolNameProposeProjectRename)
	}

	// 3. 携带 repo_id 与 suggested_name 正常调用，返回明确待确认文案。
	res, err := router.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess-codex-main",
		ToolName:      mcpbridge.ToolNameProposeProjectRename,
		ArgumentsJSON: `{"repo_id":"repo-1","suggested_name":"幽篁核心"}`,
	})
	if err != nil {
		t.Fatalf("CallTool failed: %v", err)
	}
	if res.IsError {
		t.Fatalf("expected IsError=false, got content=%q", res.Content)
	}
	if !strings.Contains(res.Content, "已向用户界面提交项目改名确认卡，等待用户确认后生效（未直接修改）") {
		t.Fatalf("unexpected success message: %q", res.Content)
	}
	if gotSessionID != "sess-codex-main" || gotRepoID != "repo-1" || gotSuggested != "幽篁核心" {
		t.Fatalf("unexpected propose args: session=%q repo=%q suggested=%q", gotSessionID, gotRepoID, gotSuggested)
	}

	// 4. 省略 suggested_name 时传空字符串交由后端模型建议。
	res, err = router.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess-codex-main",
		ToolName:      mcpbridge.ToolNameProposeProjectRename,
		ArgumentsJSON: `{"repo_id":"repo-2"}`,
	})
	if err != nil || res.IsError {
		t.Fatalf("CallTool without suggested_name failed: err=%v res=%+v", err, res)
	}
	if gotRepoID != "repo-2" || gotSuggested != "" {
		t.Fatalf("expected empty suggested_name, got repo=%q suggested=%q", gotRepoID, gotSuggested)
	}

	// 5. 缺失 repo_id 或非法 JSON 返回清晰 IsError 提示。
	for _, badArgs := range []string{``, `{bad-json`, `{"suggested_name":"只有名字"}`} {
		badRes, callErr := router.CallTool(ctx, contracts.MCPToolCallRequest{
			SessionID:     "sess-codex-main",
			ToolName:      mcpbridge.ToolNameProposeProjectRename,
			ArgumentsJSON: badArgs,
		})
		if callErr != nil {
			t.Fatalf("CallTool(%q) unexpected transport error: %v", badArgs, callErr)
		}
		if !badRes.IsError {
			t.Fatalf("CallTool(%q) expected IsError=true, got %+v", badArgs, badRes)
		}
	}

	// 6. 后端返回 ErrCapabilityDisabled / ErrPreconditionFailed / ErrInvalidArgument 时透出清晰错误文案。
	for _, tc := range []struct {
		err     error
		wantSub string
	}{
		{contracts.ErrCapabilityDisabled, "建议项目名称"},
		{contracts.ErrInvalidArgument, "非法字符"},
		{contracts.ErrPreconditionFailed, "活跃挂载项目"},
	} {
		proposeErr = tc.err
		errRes, callErr := router.CallTool(ctx, contracts.MCPToolCallRequest{
			SessionID:     "sess-codex-main",
			ToolName:      mcpbridge.ToolNameProposeProjectRename,
			ArgumentsJSON: `{"repo_id":"repo-1","suggested_name":"候选名"}`,
		})
		if callErr != nil || !errRes.IsError || !strings.Contains(errRes.Content, tc.wantSub) {
			t.Fatalf("proposeErr=%v: got res=%+v err=%v want substring %q", tc.err, errRes, callErr, tc.wantSub)
		}
	}
}
