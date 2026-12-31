package plugin

import (
	"context"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// Stage 1.4 QueryPluginData、看板状态双向登记与 ui:navigate 安全门禁测试
// ==============================

type stubStage1Plugin struct {
	lastBoardSession string
	tracked          map[string]*pluginv1.BoardStatusItem
}

func (p *stubStage1Plugin) GetView(context.Context, *pluginsdk.HostClient, *pluginv1.GetViewRequest) (*pluginv1.GetViewResponse, error) {
	return &pluginv1.GetViewResponse{Document: &pluginv1.ViewDocument{ViewId: "main"}}, nil
}

func (p *stubStage1Plugin) InvokeAction(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	switch req.GetActionId() {
	case "jump_valid":
		return &pluginv1.InvokeActionResponse{
			Ok:             true,
			NavigateTarget: &pluginv1.PluginUiNavigateTarget{Module: "files", MountId: "m-1", RelativePath: "src/app.go", Line: 28},
		}, nil
	case "jump_escape":
		return &pluginv1.InvokeActionResponse{
			Ok:             true,
			NavigateTarget: &pluginv1.PluginUiNavigateTarget{Module: "files", MountId: "m-1", RelativePath: "../etc/passwd"},
		}, nil
	default:
		return &pluginv1.InvokeActionResponse{Ok: true}, nil
	}
}

func (p *stubStage1Plugin) QueryData(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.QueryDataRequest) (*pluginv1.QueryDataResponse, error) {
	return &pluginv1.QueryDataResponse{
		Etag:         `"etag-pr-251-files"`,
		PayloadJson:  `{"key":"` + req.GetDataKey() + `","count":2}`,
		StaleAfterMs: 30000,
	}, nil
}

func (p *stubStage1Plugin) GetBoardStatus(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.GetBoardStatusRequest) (*pluginv1.GetBoardStatusResponse, error) {
	p.lastBoardSession = req.GetSessionId()
	var items []*pluginv1.BoardStatusItem
	for _, it := range p.tracked {
		items = append(items, it)
	}
	return &pluginv1.GetBoardStatusResponse{Items: items}, nil
}

func (p *stubStage1Plugin) TrackBoardStatus(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.TrackBoardStatusRequest) (*pluginv1.TrackBoardStatusResponse, error) {
	if p.tracked == nil {
		p.tracked = make(map[string]*pluginv1.BoardStatusItem)
	}
	item := &pluginv1.BoardStatusItem{
		Id:           req.GetTargetKey(),
		Label:        req.GetDisplayHint(),
		Lifecycle:    "active",
		TrackSource:  req.GetSource(),
		CanonicalUrl: req.GetCanonicalUrl(),
		OpenViewId:   "pr-251",
		OpenSheet:    true,
		Removable:    true,
	}
	p.tracked[item.Id] = item
	return &pluginv1.TrackBoardStatusResponse{Ok: true, Item: item, Items: []*pluginv1.BoardStatusItem{item}}, nil
}

func (p *stubStage1Plugin) UntrackBoardStatus(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.UntrackBoardStatusRequest) (*pluginv1.UntrackBoardStatusResponse, error) {
	delete(p.tracked, req.GetItemId())
	return &pluginv1.UntrackBoardStatusResponse{Ok: true}, nil
}

type staticScopeResolver struct {
	scope InvocationScope
}

func (r staticScopeResolver) ResolveInvocationScope(context.Context, string, string, []string) (InvocationScope, error) {
	return r.scope, nil
}

func TestQueryPluginDataBoardTrackingAndUiNavigateGuards(t *testing.T) {
	ctx := context.Background()
	notices := &spyNoticePublisher{}
	broker := NewBroker(BrokerConfig{
		PluginDataDir: t.TempDir(),
		Notices:       notices,
		Domains: HostDomainProviders{
			ScopeResolver: staticScopeResolver{scope: InvocationScope{
				ProjectID:       "proj-1",
				BoundSessionID:  "sess-42",
				AllowedMountIDs: []string{"m-1"},
			}},
		},
	})
	defer broker.Close()

	impl := &stubStage1Plugin{}
	m := &Manifest{
		SchemaVersion: 1,
		ID:            "verdor-workbench-test",
		DisplayName:   "Workbench Test",
		Version:       "0.2.0",
		Runtime:       RuntimeConfig{Kind: "builtin", MinHostProtocol: 1},
		Builtin:       testBuiltinDefaultEnabled(),
		Abilities: AbilitiesConfig{
			Provides: []string{pluginsdk.AbilityUIRightSide, pluginsdk.AbilityUISDUI, pluginsdk.AbilityBoardStatus},
			Uses:     []string{pluginsdk.AbilityHostUiEffect},
		},
		Permissions: []string{"ui:navigate"},
		RightSide: &RightSideConfig{
			Register: true,
			Sheet:    &RightSideSheetConfig{Enabled: true, Policy: "sheet-on-select"},
		},
	}
	srv := pluginsdk.NewServer(pluginsdk.ServeConfig{
		PluginID:     m.ID,
		Version:      m.Version,
		Views:        impl,
		DataQueries:  impl,
		BoardStatus:  impl,
		BoardTracker: impl,
	})
	if err := broker.RegisterBuiltin(BuiltinPluginEntry{Manifest: m, Server: srv}); err != nil {
		t.Fatalf("RegisterBuiltin: %v", err)
	}

	// 1. QueryPluginData 首次返回完整切片 JSON，再次携带相同 KnownEtag 时协商返回 NotModified=true 且剥离重复载荷。
	q1, err := broker.QueryPluginData(ctx, &corev1.QueryPluginDataRequest{
		PluginId: m.ID,
		DataKey:  "pr:251:files",
	})
	if err != nil || q1.GetNotModified() || !strings.Contains(q1.GetPayloadJson(), "pr:251:files") {
		t.Fatalf("QueryPluginData initial fetch failed: %+v err=%v", q1, err)
	}
	q304, err := broker.QueryPluginData(ctx, &corev1.QueryPluginDataRequest{
		PluginId:  m.ID,
		DataKey:   "pr:251:files",
		KnownEtag: q1.GetEtag(),
	})
	if err != nil || !q304.GetNotModified() || q304.GetPayloadJson() != "" {
		t.Fatalf("expected ETag 304 NotModified with empty payload, got %+v err=%v", q304, err)
	}

	// 2. TrackPluginBoardStatus -> ListPluginBoardStatus(session_id) -> UntrackPluginBoardStatus 全链路。
	trResp, err := broker.TrackPluginBoardStatus(ctx, &corev1.TrackPluginBoardStatusRequest{
		PluginId:     m.ID,
		SessionId:    "sess-42",
		TargetKey:    "pr-251",
		DisplayHint:  "PR #251",
		CanonicalUrl: "https://github.com/VerdorAI/VerdorDaemon/pull/251",
		Source:       "manual",
	})
	if err != nil || !trResp.GetOk() || trResp.GetItem().GetPluginDisplayName() != "Workbench Test" || !trResp.GetItem().GetOpenSheet() {
		t.Fatalf("TrackPluginBoardStatus failed: %+v err=%v", trResp, err)
	}
	listBS, err := broker.ListPluginBoardStatus(ctx, &corev1.ListPluginBoardStatusRequest{SessionId: "sess-42"})
	if err != nil || impl.lastBoardSession != "sess-42" || len(listBS.GetItems()) != 1 || listBS.GetItems()[0].GetTrackSource() != "manual" {
		t.Fatalf("ListPluginBoardStatus session propagation failed: lastSess=%q resp=%+v err=%v", impl.lastBoardSession, listBS, err)
	}
	unResp, err := broker.UntrackPluginBoardStatus(ctx, &corev1.UntrackPluginBoardStatusRequest{
		PluginId:  m.ID,
		SessionId: "sess-42",
		ItemId:    "pr-251",
	})
	if err != nil || !unResp.GetOk() || len(unResp.GetItems()) != 0 {
		t.Fatalf("UntrackPluginBoardStatus failed: %+v err=%v", unResp, err)
	}

	// 3. InvokePluginAction 与 EmitUiEffectForAuth 的 ui:navigate 权限、模块白名单、挂载作用域与路径穿越拦截。
	actOK, err := broker.InvokePluginAction(ctx, &corev1.InvokePluginActionRequest{
		PluginId:  m.ID,
		SessionId: "sess-42",
		ActionId:  "jump_valid",
	})
	if err != nil || actOK.GetNavigateTarget().GetRelativePath() != "src/app.go" || actOK.GetNavigateTarget().GetLine() != 28 {
		t.Fatalf("InvokePluginAction valid navigate failed: %+v err=%v", actOK, err)
	}
	if _, err := broker.InvokePluginAction(ctx, &corev1.InvokePluginActionRequest{
		PluginId:  m.ID,
		SessionId: "sess-42",
		ActionId:  "jump_escape",
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected '../etc/passwd' navigate_target rejected with InvalidArgument, got %v", err)
	}

	hub := broker.CallbackHub()
	authWithNav := &PluginSessionAuth{
		PluginID:           m.ID,
		Manifest:           m,
		GrantedPermissions: []string{"ui:navigate"},
		Scope:              InvocationScope{ProjectID: "proj-1", BoundSessionID: "sess-42", AllowedMountIDs: []string{"m-1"}, GrantRevision: 1},
	}
	authNoNav := authWithNav.WithInvocationScope(authWithNav.Scope)
	authNoNav.GrantedPermissions = nil

	if _, err := hub.EmitUiEffectForAuth(ctx, authNoNav, &pluginv1.EmitUiEffectRequest{
		NavigateTarget: &pluginv1.PluginUiNavigateTarget{Module: "files", MountId: "m-1", RelativePath: "a.go"},
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected missing ui:navigate rejected with PermissionDenied, got %v", err)
	}
	if _, err := hub.EmitUiEffectForAuth(ctx, authWithNav, &pluginv1.EmitUiEffectRequest{
		NavigateTarget: &pluginv1.PluginUiNavigateTarget{Module: "terminal", MountId: "m-1", RelativePath: "a.go"},
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected unsupported module 'terminal' rejected, got %v", err)
	}
	if _, err := hub.EmitUiEffectForAuth(ctx, authWithNav, &pluginv1.EmitUiEffectRequest{
		NavigateTarget: &pluginv1.PluginUiNavigateTarget{Module: "git", MountId: "m-evil", RelativePath: "a.go"},
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected cross-mount navigate rejected with SCOPE_MISMATCH, got %v", err)
	}
	for _, badPath := range []string{"../escape.go", "/etc/passwd", `win\path.go`, "a/../b.go"} {
		if _, err := hub.EmitUiEffectForAuth(ctx, authWithNav, &pluginv1.EmitUiEffectRequest{
			NavigateTarget: &pluginv1.PluginUiNavigateTarget{Module: "files", MountId: "m-1", RelativePath: badPath},
		}); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("badPath=%q expected InvalidArgument, got %v", badPath, err)
		}
	}

	if _, err := hub.EmitUiEffectForAuth(ctx, authWithNav, &pluginv1.EmitUiEffectRequest{
		RefreshBoardStatus: true,
		NavigateTarget:     &pluginv1.PluginUiNavigateTarget{Module: "git", MountId: "m-1", RelativePath: "pkg/a.go", Line: 12, Staged: true},
	}); err != nil {
		t.Fatalf("valid EmitUiEffectForAuth failed: %v", err)
	}
	notices.mu.Lock()
	lastEffect := notices.effects[len(notices.effects)-1]
	notices.mu.Unlock()
	if !lastEffect.GetRefreshBoardStatus() || lastEffect.GetSessionId() != "sess-42" || lastEffect.GetNavigateTarget().GetModule() != "git" {
		t.Fatalf("unexpected broadcasted PluginUiEffectNotice: %+v", lastEffect)
	}
}
