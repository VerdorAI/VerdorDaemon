package mcpbridge_test

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/mcpbridge"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

func openTagToolTestStore(t *testing.T) *storage.SQLiteStore {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "daemon", "tags.sqlite3")
	store, err := storage.Open(dbPath)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func TestManageSessionTagsMCPToolLifecycleAndNoDeltaPollution(t *testing.T) {
	ctx := context.Background()
	store := openTagToolTestStore(t)

	const sessionID = "sess-mcp-tags-1"
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     sessionID,
		Title:         "AI 协同打标测试",
		WorkspaceRoot: "/tmp/ws",
		ModelID:       "claude-opus-4-6",
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	// 预置一个全局标签定义，验证 AI 优先命中已有定义（大小写不敏感）。
	preset, err := store.UpsertTagDefinition(ctx, &contracts.TagDefinitionRecord{
		Name:       "BugFix",
		Icon:       "bug",
		ColorToken: "vermilion",
	})
	if err != nil {
		t.Fatalf("UpsertTagDefinition: %v", err)
	}

	notifyCount := 0
	router := mcpbridge.NewRouter()
	if err := router.RegisterTagTools(
		store,
		func(_ context.Context, sid string) (string, error) {
			if sid == sessionID {
				return "claude-opus-4-6", nil
			}
			return "", nil
		},
		func(_ context.Context, sid string) {
			if sid == sessionID {
				notifyCount++
			}
		},
	); err != nil {
		t.Fatalf("RegisterTagTools: %v", err)
	}

	// 1. 验证 Router 发现工具。
	defs, err := router.ListTools(ctx, sessionID)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	found := false
	for _, d := range defs {
		if d.Name == mcpbridge.ToolNameManageSessionTags {
			found = true
			if d.RequiresApproval {
				t.Fatalf("verdor_manage_session_tags should not require approval")
			}
		}
	}
	if !found {
		t.Fatalf("expected %s in ListTools", mcpbridge.ToolNameManageSessionTags)
	}

	// 2. action="add"：命中已有 "bugfix" + 自动创建新标签 "性能排障"（icon=tag, color=neutral）。
	res, err := router.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     sessionID,
		ToolName:      mcpbridge.ToolNameManageSessionTags,
		ArgumentsJSON: `{"action":"add","tags":["bugfix","性能排障"],"reason":"排查渲染卡顿"}`,
	})
	if err != nil {
		t.Fatalf("CallTool add err: %v", err)
	}
	if res.IsError {
		t.Fatalf("CallTool add returned IsError=true: %s", res.Content)
	}
	if notifyCount != 1 {
		t.Fatalf("expected 1 notify callback after add, got %d", notifyCount)
	}

	bindings, err := store.GetSessionTags(ctx, sessionID)
	if err != nil {
		t.Fatalf("GetSessionTags: %v", err)
	}
	if len(bindings) != 2 {
		t.Fatalf("expected 2 bindings, got %d", len(bindings))
	}
	for _, b := range bindings {
		if b.Origin != contracts.TagOriginAI {
			t.Fatalf("expected origin=ai, got %q", b.Origin)
		}
		if b.TaggedByModel != "claude-opus-4-6" || b.Reason != "排查渲染卡顿" {
			t.Fatalf("unexpected AI provenance metadata: %+v", b)
		}
		if b.TagID == preset.TagID {
			if b.Icon != "bug" || b.ColorToken != "vermilion" {
				t.Fatalf("expected reused preset icon/color, got %+v", b)
			}
		} else {
			if b.Name != "性能排障" || b.Icon != "tag" || b.ColorToken != "neutral" {
				t.Fatalf("expected auto-created tag defaults (tag/neutral), got %+v", b)
			}
		}
	}

	// 硬红线：AI 打标绝不写入 session_context_deltas！
	deltaCount, err := store.CountPendingContextDeltas(ctx, sessionID)
	if err != nil {
		t.Fatalf("CountPendingContextDeltas: %v", err)
	}
	if deltaCount != 0 {
		t.Fatalf("AI tag add MUST NOT write to session_context_deltas, got %d", deltaCount)
	}

	// 3. 单次上限 3 个校验。
	overRes, err := router.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     sessionID,
		ToolName:      mcpbridge.ToolNameManageSessionTags,
		ArgumentsJSON: `{"action":"add","tags":["t1","t2","t3","t4"]}`,
	})
	if err != nil {
		t.Fatalf("CallTool >3 err: %v", err)
	}
	if !overRes.IsError {
		t.Fatalf("expected IsError=true when adding >3 tags in single call, got: %s", overRes.Content)
	}

	// 4. action="list" 返回当前会话标签与全局可用定义。
	listRes, err := router.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     sessionID,
		ToolName:      mcpbridge.ToolNameManageSessionTags,
		ArgumentsJSON: `{"action":"list"}`,
	})
	if err != nil || listRes.IsError {
		t.Fatalf("CallTool list failed: err=%v res=%+v", err, listRes)
	}
	var listPayload struct {
		SessionTags   []map[string]any `json:"sessionTags"`
		AvailableTags []map[string]any `json:"availableTags"`
	}
	if err := json.Unmarshal([]byte(listRes.Content), &listPayload); err != nil {
		t.Fatalf("unmarshal list payload: %v", err)
	}
	if len(listPayload.SessionTags) != 2 || len(listPayload.AvailableTags) != 2 {
		t.Fatalf("unexpected list counts: session=%d available=%d", len(listPayload.SessionTags), len(listPayload.AvailableTags))
	}

	// 5. action="remove" 移除当前会话绑定，但绝不删除全局标签定义，也绝不写入 delta。
	rmRes, err := router.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     sessionID,
		ToolName:      mcpbridge.ToolNameManageSessionTags,
		ArgumentsJSON: `{"action":"remove","tags":["BUGFIX"]}`,
	})
	if err != nil || rmRes.IsError {
		t.Fatalf("CallTool remove failed: err=%v res=%+v", err, rmRes)
	}
	if notifyCount != 2 {
		t.Fatalf("expected notifyCount=2 after remove, got %d", notifyCount)
	}

	remaining, _ := store.GetSessionTags(ctx, sessionID)
	if len(remaining) != 1 || remaining[0].Name != "性能排障" {
		t.Fatalf("expected only 性能排障 remaining, got %+v", remaining)
	}
	if _, err := store.GetTagDefinition(ctx, preset.TagID); err != nil {
		t.Fatalf("global tag definition must NOT be deleted on MCP remove: %v", err)
	}
	deltaCount, _ = store.CountPendingContextDeltas(ctx, sessionID)
	if deltaCount != 0 {
		t.Fatalf("AI tag remove MUST NOT write to session_context_deltas, got %d", deltaCount)
	}

	// 6. 单会话上限 8 个标签保护（当前已有 1 个，继续分批添加 7 个到 8 个后，第 9 个必须失败）。
	for _, batch := range []string{
		`{"action":"add","tags":["a1","a2","a3"]}`,
		`{"action":"add","tags":["a4","a5","a6"]}`,
		`{"action":"add","tags":["a7"]}`,
	} {
		r, callErr := router.CallTool(ctx, contracts.MCPToolCallRequest{
			SessionID:     sessionID,
			ToolName:      mcpbridge.ToolNameManageSessionTags,
			ArgumentsJSON: batch,
		})
		if callErr != nil || r.IsError {
			t.Fatalf("batch %s failed: err=%v res=%+v", batch, callErr, r)
		}
	}
	capRes, err := router.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     sessionID,
		ToolName:      mcpbridge.ToolNameManageSessionTags,
		ArgumentsJSON: `{"action":"add","tags":["a8"]}`,
	})
	if err != nil {
		t.Fatalf("CallTool cap check err: %v", err)
	}
	if !capRes.IsError {
		t.Fatalf("expected IsError=true when exceeding 8 tags per session, got %s", capRes.Content)
	}
}
