package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 内部数据结构与插件实例
// ==============================

type taskItem struct {
	ID     string `json:"id"`     // 任务唯一编号（例如 TASK-1）
	Title  string `json:"title"`  // 任务标题
	Status string `json:"status"` // 任务状态（open 或 done）
}

// demoGrpcPlugin 在单个实例内实现全套参考 Ability Provider 接口。
type demoGrpcPlugin struct {
	mu       sync.Mutex // 保护任务列表、版本计数与终端游标并发安全
	tasks    []taskItem // 内存维护的演示任务列表
	dataRev  uint64     // SDUI 视图数据版本号，随任务变更单调递增
	frameRev uint64     // TUI 画布帧版本号，用于判断是否输出差分脏行
	cursor   int        // TUI 列表当前高亮行索引
}

func newDemoGrpcPlugin() *demoGrpcPlugin {
	return &demoGrpcPlugin{
		dataRev: 1,
		tasks: []taskItem{
			{ID: "TASK-1", Title: "验证 Verdor 开放 Ability 契约", Status: "done"},
			{ID: "TASK-2", Title: "测试 SDUI 缓存协商 NOT_MODIFIED", Status: "open"},
			{ID: "TASK-3", Title: "核对日和/墨竹主题同步换肤", Status: "open"},
		},
	}
}

// ==============================
// ToolProvider 接口实现
// ==============================

// Tools 实现 [pluginsdk.ToolProvider]，声明演示只读与需人工审批的任务管理 AI 工具。
func (p *demoGrpcPlugin) Tools() []*pluginv1.ToolDefinition {
	return []*pluginv1.ToolDefinition{
		{
			Name:             "list_tasks",
			Description:      "List tasks managed by demo-grpc-plugin",
			RequiresApproval: false,
			InputSchemaJson:  `{"type":"object","properties":{"status":{"type":"string"}}}`,
		},
		{
			Name:             "create_task",
			Description:      "Create a task and emit a live ViewPatch + open_tab UI effect",
			RequiresApproval: true,
			InputSchemaJson:  `{"type":"object","properties":{"title":{"type":"string"}},"required":["title"]}`,
		},
	}
}

// CallTool 实现 [pluginsdk.ToolProvider]，执行 `list_tasks` 或 `create_task` 并向宿主推送视图补丁。
func (p *demoGrpcPlugin) CallTool(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.CallToolRequest) (*pluginv1.CallToolResponse, error) {
	switch req.GetToolName() {
	case "list_tasks":
		p.mu.Lock()
		raw, _ := json.Marshal(p.tasks)
		p.mu.Unlock()
		return &pluginv1.CallToolResponse{Ok: true, OutputJson: string(raw)}, nil

	case "create_task":
		var in struct {
			Title string `json:"title"` // 待创建任务标题
		}
		_ = json.Unmarshal([]byte(req.GetInputJson()), &in)
		title := strings.TrimSpace(in.Title)
		if title == "" {
			title = "AI 创建的新任务"
		}

		p.mu.Lock()
		p.dataRev++
		item := taskItem{
			ID:     fmt.Sprintf("TASK-%d", len(p.tasks)+1),
			Title:  title,
			Status: "open",
		}
		p.tasks = append(p.tasks, item)
		rev := p.dataRev
		p.mu.Unlock()

		itemJSON, _ := json.Marshal([]taskItem{item})
		if host != nil {
			_ = host.EmitUiEffect(ctx, &pluginv1.EmitUiEffectRequest{
				ViewId:       "main",
				OpenTab:      true,
				RefreshView:  true,
				ToastMessage: fmt.Sprintf("已创建任务 %s：%s", item.ID, item.Title),
				ToastLevel:   "info",
				Patches: []*pluginv1.ViewPatch{
					{
						DataRev:     rev,
						Op:          "append_items",
						Path:        "/tasks",
						PayloadJson: string(itemJSON),
					},
				},
			})
		}
		outJSON, _ := json.Marshal(item)
		return &pluginv1.CallToolResponse{Ok: true, OutputJson: string(outJSON)}, nil

	default:
		return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: "unknown tool: " + req.GetToolName()}, nil
	}
}

// ==============================
// ViewProvider 接口实现
// ==============================

// GetView 实现 [pluginsdk.ViewProvider]，返回演示任务看板的声明式 SDUI 视图文档与运行状态。
func (p *demoGrpcPlugin) GetView(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.GetViewRequest) (*pluginv1.GetViewResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	stateBytes, _ := json.Marshal(map[string]any{
		"activeTab": "all",
		"tasks":     p.tasks,
		"slot":      req.GetSlot(),
	})

	title := "Demo 工作台"
	if req.GetSlot() == "sheet" {
		title = "Demo 工作台 · 详情 Sheet"
	}

	return &pluginv1.GetViewResponse{
		Document: &pluginv1.ViewDocument{
			ViewId:    req.GetViewId(),
			DataRev:   p.dataRev,
			Title:     title,
			Subtitle:  "go-grpc-plugins · 四端原生 SDUI + 缓存协商",
			StateJson: string(stateBytes),
			Root: &pluginv1.ViewNode{
				Id:        "root",
				Kind:      "stack",
				Surface:   "base",
				PropsJson: `{"direction":"col"}`,
				Children: []*pluginv1.ViewNode{
					{
						Id:        "summary-row",
						Kind:      "stack",
						PropsJson: `{"direction":"row"}`,
						Children: []*pluginv1.ViewNode{
							{Id: "badge-runtime", Kind: "badge", Text: "gRPC Runtime", Tone: "primary"},
							{Id: "stat-total", Kind: "stat", Label: "任务总数", Text: "{{len(state.tasks)}}", Tone: "amber"},
						},
					},
					{
						Id:        "task-table",
						Kind:      "table",
						StateKey:  "tasks",
						ActionId:  "open_task_detail",
						PropsJson: `{"row_key":"id","columns":[{"key":"id","label":"ID"},{"key":"title","label":"任务"},{"key":"status","label":"状态"}]}`,
					},
				},
			},
			FooterActions: []*pluginv1.ViewNode{
				{
					Id:         "btn-add-sample",
					Kind:       "button",
					Label:      "新增演示任务",
					Tone:       "primary",
					ActionId:   "add_sample",
					ActionKind: "call_plugin_action",
				},
			},
		},
	}, nil
}

// InvokeAction 实现 [pluginsdk.ViewProvider]，响应表格行展开 Sheet 或新增演示任务按钮动作。
func (p *demoGrpcPlugin) InvokeAction(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	switch req.GetActionId() {
	case "open_task_detail":
		var row taskItem
		_ = json.Unmarshal([]byte(req.GetPayloadJson()), &row)
		return &pluginv1.InvokeActionResponse{
			Ok:          true,
			OpenSheet:   true,
			FocusItemId: row.ID,
			ResultJson:  req.GetPayloadJson(),
		}, nil
	case "add_sample":
		p.mu.Lock()
		p.dataRev++
		item := taskItem{
			ID:     fmt.Sprintf("TASK-%d", len(p.tasks)+1),
			Title:  fmt.Sprintf("通过 SDUI 按钮新增 #%d", p.dataRev),
			Status: "open",
		}
		p.tasks = append(p.tasks, item)
		rev := p.dataRev
		p.mu.Unlock()
		payload, _ := json.Marshal([]taskItem{item})
		return &pluginv1.InvokeActionResponse{
			Ok: true,
			Patches: []*pluginv1.ViewPatch{
				{DataRev: rev, Op: "append_items", Path: "/tasks", PayloadJson: string(payload)},
			},
		}, nil
	default:
		return &pluginv1.InvokeActionResponse{Ok: true, ResultJson: `{"handled":true}`}, nil
	}
}

// ==============================
// LinkCard、TUI 与看板能力实现
// ==============================

// ResolveLinkCard 实现 [pluginsdk.LinkCardProvider]，匹配并解析演示任务 URL 的悬浮引用卡片。
func (p *demoGrpcPlugin) ResolveLinkCard(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.ResolveLinkCardRequest) (*pluginv1.ResolveLinkCardResponse, error) {
	if !strings.HasPrefix(req.GetUrl(), "https://demo.verdor.dev/tasks/") {
		return &pluginv1.ResolveLinkCardResponse{Matched: false}, nil
	}
	taskID := strings.TrimPrefix(req.GetUrl(), "https://demo.verdor.dev/tasks/")
	return &pluginv1.ResolveLinkCardResponse{
		Matched: true,
		Ok:      true,
		Card: &pluginv1.LinkCard{
			Template: "reference",
			Label:    "Demo Task",
			End:      taskID,
			Title:    fmt.Sprintf("任务 %s", taskID),
			Body:     "由外部 demo-grpc-plugin 通过 link.card@v1 实时解析。",
			Badges: []*pluginv1.LinkCardBadge{
				{Text: "gRPC", Tone: "primary", Icon: "Plug"},
			},
			FooterText:   "demo-grpc-plugin",
			CanonicalUrl: req.GetUrl(),
		},
	}, nil
}

// RenderTui 实现 [pluginsdk.TuiCanvasProvider]，输出全量终端帧或基于光标移动的行级脏行差分。
func (p *demoGrpcPlugin) RenderTui(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.RenderTuiRequest) (*pluginv1.RenderTuiResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if req.GetKeyEvent() == "Char('j')" || req.GetKeyEvent() == "Down" {
		if p.cursor+1 < len(p.tasks) {
			p.cursor++
		}
	} else if req.GetKeyEvent() == "Char('k')" || req.GetKeyEvent() == "Up" {
		if p.cursor > 0 {
			p.cursor--
		}
	}
	p.frameRev++

	// 当客户端已完成首帧渲染时，仅下发发生变化的脏行以降低终端重绘开销。
	if req.GetLastFrameRev() > 0 {
		return &pluginv1.RenderTuiResponse{
			FrameRev: p.frameRev,
			DirtyRows: []*pluginv1.TuiDirtyRow{
				{
					Row:      2,
					AnsiLine: fmt.Sprintf("  ▶ Active Row: %d / %d (%s)", p.cursor+1, len(p.tasks), p.tasks[p.cursor].Title),
				},
			},
		}, nil
	}

	var b strings.Builder
	fmt.Fprintf(&b, "Verdor Demo TUI Canvas (%dx%d)\n", req.GetCols(), req.GetRows())
	b.WriteString("────────────────────────────────────────\n")
	fmt.Fprintf(&b, "  ▶ Active Row: %d / %d (%s)\n", p.cursor+1, len(p.tasks), p.tasks[p.cursor].Title)
	for i, t := range p.tasks {
		marker := " "
		if i == p.cursor {
			marker = ">"
		}
		fmt.Fprintf(&b, "%s [%s] %s (%s)\n", marker, t.ID, t.Title, t.Status)
	}
	return &pluginv1.RenderTuiResponse{
		FrameRev:  p.frameRev,
		AnsiFrame: b.String(),
	}, nil
}

// GetBoardStatus 实现 [pluginsdk.BoardStatusProvider]，向实况看板回报当前未完成演示任务计数。
func (p *demoGrpcPlugin) GetBoardStatus(_ context.Context, _ *pluginsdk.HostClient, _ *pluginv1.GetBoardStatusRequest) (*pluginv1.GetBoardStatusResponse, error) {
	p.mu.Lock()
	openCount := 0
	for _, t := range p.tasks {
		if t.Status != "done" {
			openCount++
		}
	}
	p.mu.Unlock()
	return &pluginv1.GetBoardStatusResponse{
		Items: []*pluginv1.BoardStatusItem{
			{
				Id:    "demo-tasks",
				Label: "Demo Tasks",
				Value: fmt.Sprintf("%d open", openCount),
				Tone:  "primary",
			},
		},
	}, nil
}

// ==============================
// 进程入口
// ==============================

func main() {
	impl := newDemoGrpcPlugin()
	if err := pluginsdk.Serve(pluginsdk.ServeConfig{
		PluginID: "demo-grpc-plugin",
		Version:  "0.1.0",
		ProvidedAbilities: []string{
			pluginsdk.AbilityAITools,
			pluginsdk.AbilityUIRightSide,
			pluginsdk.AbilityUISDUI,
			pluginsdk.AbilityUIIframe,
			pluginsdk.AbilityUITuiCanvas,
			pluginsdk.AbilityLinkCard,
			pluginsdk.AbilityBoardStatus,
		},
		UsedAbilities: []string{
			pluginsdk.AbilityHostSecret,
			pluginsdk.AbilityHostSession,
			pluginsdk.AbilityHostUiEffect,
		},
		Tools:       impl,
		Views:       impl,
		LinkCards:   impl,
		TuiCanvas:   impl,
		BoardStatus: impl,
	}); err != nil {
		os.Exit(1)
	}
}
