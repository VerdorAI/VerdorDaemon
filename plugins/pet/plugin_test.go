package pet

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"io/fs"
	"strings"
	"sync"
	"testing"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc"
)

// mockHostCallbackClient 实现 verdor-pet 依赖的 HostCallbackServiceClient 子集用于纯单测隔离验证。
type mockHostCallbackClient struct {
	pluginv1.HostCallbackServiceClient
	mu           sync.Mutex
	settings     map[string]string
	subscribed   []string
	openReqs     []*pluginv1.OpenPluginWindowRequest
	updateReqs   []*pluginv1.UpdatePluginWindowRequest
	closeReqs    []*pluginv1.ClosePluginWindowRequest
	listCalls    int
	uiEffects    []*pluginv1.EmitUiEffectRequest
	listRespWins []*pluginv1.PluginOpenWindowSnapshot
}

func newMockHost() (*mockHostCallbackClient, *pluginsdk.HostClient) {
	m := &mockHostCallbackClient{
		settings: make(map[string]string),
		listRespWins: []*pluginv1.PluginOpenWindowSnapshot{
			{WindowKey: "mascot", Preset: pluginsdk.WindowPresetOverlay, Visible: true, AlwaysOnTop: true},
		},
	}
	return m, pluginsdk.NewHostClient(m, "test-token")
}

func (m *mockHostCallbackClient) GetSetting(_ context.Context, req *pluginv1.GetSettingRequest, _ ...grpc.CallOption) (*pluginv1.GetSettingResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.settings[req.GetKey()]
	return &pluginv1.GetSettingResponse{Found: ok, ValueJson: v}, nil
}

func (m *mockHostCallbackClient) SetSetting(_ context.Context, req *pluginv1.SetSettingRequest, _ ...grpc.CallOption) (*pluginv1.SetSettingResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.settings[req.GetKey()] = req.GetValueJson()
	return &pluginv1.SetSettingResponse{Ok: true, Revision: 1}, nil
}

func (m *mockHostCallbackClient) DeleteSetting(_ context.Context, req *pluginv1.DeleteSettingRequest, _ ...grpc.CallOption) (*pluginv1.DeleteSettingResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.settings, req.GetKey())
	return &pluginv1.DeleteSettingResponse{Ok: true, Deleted: true}, nil
}

func (m *mockHostCallbackClient) EmitPluginLog(_ context.Context, _ *pluginv1.EmitPluginLogRequest, _ ...grpc.CallOption) (*pluginv1.EmitPluginLogResponse, error) {
	return &pluginv1.EmitPluginLogResponse{Ok: true}, nil
}

func (m *mockHostCallbackClient) UpdateEventSubscription(_ context.Context, req *pluginv1.UpdateEventSubscriptionRequest, _ ...grpc.CallOption) (*pluginv1.UpdateEventSubscriptionResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.subscribed = append([]string(nil), req.GetDomains()...)
	return &pluginv1.UpdateEventSubscriptionResponse{Ok: true, ActiveDomains: req.GetDomains()}, nil
}

func (m *mockHostCallbackClient) OpenPluginWindow(_ context.Context, req *pluginv1.OpenPluginWindowRequest, _ ...grpc.CallOption) (*pluginv1.OpenPluginWindowResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.openReqs = append(m.openReqs, req)
	return &pluginv1.OpenPluginWindowResponse{Ok: true, WindowKey: req.GetWindowKey()}, nil
}

func (m *mockHostCallbackClient) UpdatePluginWindow(_ context.Context, req *pluginv1.UpdatePluginWindowRequest, _ ...grpc.CallOption) (*pluginv1.UpdatePluginWindowResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.updateReqs = append(m.updateReqs, req)
	return &pluginv1.UpdatePluginWindowResponse{Ok: true}, nil
}

func (m *mockHostCallbackClient) ClosePluginWindow(_ context.Context, req *pluginv1.ClosePluginWindowRequest, _ ...grpc.CallOption) (*pluginv1.ClosePluginWindowResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closeReqs = append(m.closeReqs, req)
	return &pluginv1.ClosePluginWindowResponse{Ok: true}, nil
}

func (m *mockHostCallbackClient) ListPluginWindows(_ context.Context, _ *pluginv1.ListPluginWindowsRequest, _ ...grpc.CallOption) (*pluginv1.ListPluginWindowsResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.listCalls++
	return &pluginv1.ListPluginWindowsResponse{Windows: m.listRespWins}, nil
}

func (m *mockHostCallbackClient) EmitUiEffect(_ context.Context, req *pluginv1.EmitUiEffectRequest, _ ...grpc.CallOption) (*pluginv1.EmitUiEffectResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.uiEffects = append(m.uiEffects, req)
	return &pluginv1.EmitUiEffectResponse{Ok: true}, nil
}

func TestEmbeddedManifestAndSpritesheetBudget(t *testing.T) {
	var mf struct {
		ID      string `json:"id"`
		Builtin struct {
			Stage          string `json:"stage"`
			DefaultEnabled bool   `json:"defaultEnabled"`
		} `json:"builtin"`
		Windows []struct {
			WindowKey        string `json:"windowKey"`
			Preset           string `json:"preset"`
			AutoOpenOnEnable bool   `json:"autoOpenOnEnable"`
		} `json:"windows"`
	}
	if err := json.Unmarshal(ManifestRaw(), &mf); err != nil {
		t.Fatalf("unmarshal manifest: %v", err)
	}
	if mf.ID != PluginID || mf.Builtin.Stage != "beta" || mf.Builtin.DefaultEnabled {
		t.Fatalf("unexpected manifest header: %+v", mf)
	}
	if len(mf.Windows) != 2 || mf.Windows[0].WindowKey != "mascot" || mf.Windows[0].AutoOpenOnEnable ||
		mf.Windows[1].WindowKey != "wardrobe" || mf.Windows[1].AutoOpenOnEnable {
		t.Fatalf("unexpected window blueprints: %+v", mf.Windows)
	}

	// 不再内置手绘假图：确认 ui/ 下无 spritesheet.png，且 overlay.html / wardrobe.html 完备。
	if _, err := fs.Stat(AssetsFS(), "ui/spritesheet.png"); err == nil {
		t.Fatal("verdor-pet must not ship a bundled synthetic spritesheet.png")
	}
	for _, htmlFile := range []string{"ui/overlay.html", "ui/wardrobe.html"} {
		b, err := fs.ReadFile(AssetsFS(), htmlFile)
		if err != nil || len(b) == 0 {
			t.Fatalf("expected embedded %s, err=%v", htmlFile, err)
		}
	}
}

func TestActivatePriorityAndTTLReduction(t *testing.T) {
	ctx := context.Background()
	mock, host := newMockHost()
	p := NewPlugin()
	now := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	p.nowFn = func() time.Time { return now }

	if err := p.OnActivate(ctx, host); err != nil {
		t.Fatalf("OnActivate failed: %v", err)
	}
	if len(mock.subscribed) != 4 {
		t.Fatalf("expected 4 subscribed event domains, got %v", mock.subscribed)
	}

	// 依次注入 running -> review -> failed -> waiting (两条 FIFO)，验证优先级与色调（含 done）。
	send := func(cursor uint64, domain, evType, sid, payload string) {
		t.Helper()
		resp, err := p.OnEvent(ctx, host, &pluginv1.OnEventRequest{
			Events: []*pluginv1.PluginEventEnvelope{{
				Cursor: cursor, Domain: domain, EventType: evType, SessionId: sid, PayloadJson: payload,
			}},
		})
		if err != nil || !resp.GetOk() || resp.GetAckCursor() != cursor {
			t.Fatalf("OnEvent(%d) failed: %+v err=%v", cursor, resp, err)
		}
	}

	send(1, "events:turn", "turn.started", "s-run", `{"title":"整理笔记"}`)
	if s := p.CurrentSummary("zh-CN"); s.State != StateRunning || s.Tone != "primary" {
		t.Fatalf("expected running/primary, got %+v", s)
	}

	send(2, "events:turn", "turn.completed", "s-rev", `{"title":"周报完成"}`)
	if s := p.CurrentSummary("zh-CN"); s.State != StateReview || s.Tone != "done" || s.WindowSummary.GetTone() != "done" {
		t.Fatalf("expected review/done, got %+v", s)
	}

	send(3, "events:turn", "turn.failed", "s-fail", `{"title":"构建受阻"}`)
	if s := p.CurrentSummary("zh-CN"); s.State != StateFailed || s.Tone != "destructive" {
		t.Fatalf("expected failed/destructive, got %+v", s)
	}

	now = now.Add(10 * time.Second)
	send(4, "events:approval", "approval.requested", "s-wait-1", `{"title":"首次待确认"}`)
	now = now.Add(10 * time.Second)
	send(5, "events:approval", "approval.requested", "s-wait-2", `{"title":"二次待确认"}`)
	if s := p.CurrentSummary("zh-CN"); s.State != StateWaiting || s.Tone != "amber" || s.TargetSessionID != "s-wait-1" || s.BadgeCount != 2 {
		t.Fatalf("expected FIFO waiting s-wait-1 (count=2), got %+v", s)
	}

	// 验证 acknowledge_session 不会篡改 waiting 审批态。
	if _, err := p.InvokeAction(ctx, host, &pluginv1.InvokeActionRequest{
		ActionId: "acknowledge_session", PayloadJson: `{"sessionId":"s-wait-1"}`,
	}); err != nil {
		t.Fatalf("acknowledge_session failed: %v", err)
	}
	if s := p.CurrentSummary("zh-CN"); s.State != StateWaiting || s.TargetSessionID != "s-wait-1" {
		t.Fatalf("waiting state must not be cleared by acknowledge_session, got %+v", s)
	}

	// 验证 TTL：1h+ 后 failed 过期；24h+ 后 waiting 过期，回落至 review(7d)；7d+ 后全部回落至 running。
	now = now.Add(2 * time.Hour)
	send(6, "events:approval", "approval.resolved", "s-wait-1", `{"status":"approved"}`)
	if s := p.CurrentSummary("zh-CN"); s.State != StateWaiting || s.TargetSessionID != "s-wait-2" {
		t.Fatalf("expected FIFO advance to s-wait-2, got %+v", s)
	}
	now = now.Add(25 * time.Hour)
	if s := p.CurrentSummary("zh-CN"); s.State != StateReview || s.TargetSessionID != "s-rev" {
		t.Fatalf("expected waiting & failed TTL expired -> review, got %+v", s)
	}
	now = now.Add(8 * 24 * time.Hour)
	if s := p.CurrentSummary("zh-CN"); s.State != StateRunning || s.TargetSessionID != "s-run" {
		t.Fatalf("expected review 7d TTL expired -> running, got %+v", s)
	}
	send(7, "events:session", "session.deleted", "s-run", `{}`)
	if s := p.CurrentSummary("zh-CN"); s.State != StateIdle || s.Tone != "muted" {
		t.Fatalf("expected idle/muted after final session removed, got %+v", s)
	}
}

func TestViewsWindowCallbacksAndCustomAppearances(t *testing.T) {
	ctx := context.Background()
	mock, host := newMockHost()
	p := NewPlugin()
	fixed := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	p.nowFn = func() time.Time { return fixed }

	// 1. 验证 mascot / mascot-popover / wardrobe 声明式视图、Codex 原版 9 行精确帧数及 NotModified 协商。
	v1, err := p.GetView(ctx, host, &pluginv1.GetViewRequest{ViewId: "mascot", Locale: "zh-CN"})
	if err != nil || v1.GetDocument().GetRoot().GetKind() != "sprite_sheet" ||
		!strings.Contains(v1.GetDocument().GetRoot().GetPropsJson(), "$host.activityState") {
		t.Fatalf("unexpected mascot view: %+v err=%v", v1, err)
	}
	var spriteProps struct {
		Pixelated bool `json:"pixelated"`
		Tracks    map[string]struct {
			Row    int `json:"row"`
			Frames int `json:"frames"`
		} `json:"tracks"`
	}
	if err := json.Unmarshal([]byte(v1.GetDocument().GetRoot().GetPropsJson()), &spriteProps); err != nil {
		t.Fatalf("unmarshal mascot sprite props: %v", err)
	}
	expectedRows := map[string][2]int{
		"idle": {0, 6}, "idle-slow": {0, 6},
		"running-right": {1, 8}, "running-left": {2, 8},
		"waving": {3, 4}, "jumping": {4, 5}, "failed": {5, 8},
		"waiting": {6, 6}, "running": {7, 6}, "review": {8, 6},
	}
	if !spriteProps.Pixelated {
		t.Fatal("expected pixelated=true for Codex sprite parity")
	}
	for name, want := range expectedRows {
		got, ok := spriteProps.Tracks[name]
		if !ok || got.Row != want[0] || got.Frames != want[1] {
			t.Fatalf("track %q mismatch: got=%+v want=(row=%d,frames=%d)", name, got, want[0], want[1])
		}
	}
	v304, err := p.GetView(ctx, host, &pluginv1.GetViewRequest{
		ViewId: "mascot", Locale: "zh-CN",
		KnownLayoutHash: v1.GetDocument().GetLayoutHash(),
		KnownDataRev:    v1.GetDocument().GetDataRev(),
	})
	if err != nil || !v304.GetNotModified() {
		t.Fatalf("expected NotModified=true, got %+v err=%v", v304, err)
	}
	pop, err := p.GetView(ctx, host, &pluginv1.GetViewRequest{ViewId: "mascot-popover", Locale: "en-US"})
	if err != nil || len(pop.GetDocument().GetFooterActions()) == 0 || pop.GetDocument().GetFooterActions()[0].GetActionId() != "open_wardrobe" {
		t.Fatalf("unexpected popover view: %+v err=%v", pop, err)
	}
	ward, err := p.GetView(ctx, host, &pluginv1.GetViewRequest{ViewId: "wardrobe", Locale: "zh-CN"})
	if err != nil || ward.GetDocument().GetViewId() != "wardrobe" {
		t.Fatalf("unexpected wardrobe view: %+v err=%v", ward, err)
	}

	// 2. 验证 open_wardrobe / close_wardrobe / QueryData(windows) 正确调用 host.window@v1。
	if res, err := p.InvokeAction(ctx, host, &pluginv1.InvokeActionRequest{ActionId: "open_wardrobe", Locale: "zh-CN"}); err != nil || !res.GetOk() {
		t.Fatalf("open_wardrobe failed: %+v err=%v", res, err)
	}
	if len(mock.openReqs) != 1 || mock.openReqs[0].GetWindowKey() != "wardrobe" ||
		mock.openReqs[0].GetPreset() != pluginsdk.WindowPresetPanel || !mock.openReqs[0].GetUserInitiated() {
		t.Fatalf("unexpected OpenPluginWindow call: %+v", mock.openReqs)
	}
	if res, err := p.InvokeAction(ctx, host, &pluginv1.InvokeActionRequest{ActionId: "close_wardrobe"}); err != nil || !res.GetOk() || len(mock.closeReqs) != 1 {
		t.Fatalf("close_wardrobe failed: %+v err=%v closeReqs=%d", res, err, len(mock.closeReqs))
	}
	if qWin, err := p.QueryData(ctx, host, &pluginv1.QueryDataRequest{DataKey: "windows"}); err != nil || !strings.Contains(qWin.GetPayloadJson(), "mascot") || mock.listCalls != 1 {
		t.Fatalf("QueryData(windows) failed: %+v err=%v listCalls=%d", qWin, err, mock.listCalls)
	}

	// 3. 验证自定义 Codex v1 图集（1536x1872 PNG 头）私有存储、读取与删除，以及非法尺寸拒绝。
	badPNG := makePNGHeaderBytes(64, 64)
	badRes, err := p.InvokeAction(ctx, host, &pluginv1.InvokeActionRequest{
		ActionId:    "save_custom_appearance",
		PayloadJson: `{"name":"坏图","dataUrl":"data:image/png;base64,` + base64.StdEncoding.EncodeToString(badPNG) + `"}`,
	})
	if err != nil || badRes.GetOk() {
		t.Fatalf("expected invalid dimension rejected, got %+v err=%v", badRes, err)
	}

	goodV1 := makePNGHeaderBytes(1536, 1872)
	goodB64 := base64.StdEncoding.EncodeToString(goodV1)
	saveRes, err := p.InvokeAction(ctx, host, &pluginv1.InvokeActionRequest{
		ActionId:    "save_custom_appearance",
		PayloadJson: `{"name":"青墨灵","dataUrl":"data:image/png;base64,` + goodB64 + `"}`,
	})
	if err != nil || !saveRes.GetOk() {
		t.Fatalf("save_custom_appearance failed: %+v err=%v", saveRes, err)
	}
	var saved CustomAppearanceMeta
	if err := json.Unmarshal([]byte(saveRes.GetResultJson()), &saved); err != nil || saved.SpriteVersion != 1 || saved.Rows != 9 {
		t.Fatalf("unexpected saved meta: %+v err=%v", saved, err)
	}

	qApp, err := p.QueryData(ctx, host, &pluginv1.QueryDataRequest{DataKey: "appearance:" + saved.ID})
	if err != nil || !strings.Contains(qApp.GetPayloadJson(), goodB64) {
		t.Fatalf("QueryData(appearance) failed: %+v err=%v", qApp, err)
	}

	// 4. 验证 register_appearance（面向 2MB+ IndexedDB Codex 宠物元数据登记）、update_prefs 限幅与删除后回空。
	regRes, err := p.InvokeAction(ctx, host, &pluginv1.InvokeActionRequest{
		ActionId:    "register_appearance",
		PayloadJson: `{"id":"cute-rem","name":"Rem","description":"Codex pet","imageFormat":"webp","imageWidth":1536,"imageHeight":2288}`,
	})
	if err != nil || !regRes.GetOk() || p.prefs.ActiveAppearanceID != "cute-rem" {
		t.Fatalf("register_appearance failed: %+v err=%v prefs=%+v", regRes, err, p.prefs)
	}
	if upd, err := p.InvokeAction(ctx, host, &pluginv1.InvokeActionRequest{
		ActionId: "update_prefs", PayloadJson: `{"scale":9.9,"rhythmMode":"lively"}`,
	}); err != nil || !upd.GetOk() {
		t.Fatalf("update_prefs failed: %+v err=%v", upd, err)
	}
	if p.prefs.Scale != 1.5 || p.prefs.RhythmMode != RhythmLively {
		t.Fatalf("expected clamped scale=1.5 & lively, got %+v", p.prefs)
	}
	if del, err := p.InvokeAction(ctx, host, &pluginv1.InvokeActionRequest{
		ActionId: "delete_custom_appearance", PayloadJson: `{"appearanceId":"cute-rem"}`,
	}); err != nil || !del.GetOk() || p.prefs.ActiveAppearanceID != saved.ID {
		t.Fatalf("delete_custom_appearance(cute-rem) failed: %+v err=%v prefs=%+v", del, err, p.prefs)
	}
	if del, err := p.InvokeAction(ctx, host, &pluginv1.InvokeActionRequest{
		ActionId: "delete_custom_appearance", PayloadJson: `{"appearanceId":"` + saved.ID + `"}`,
	}); err != nil || !del.GetOk() || p.prefs.ActiveAppearanceID != "" {
		t.Fatalf("delete_custom_appearance failed: %+v err=%v prefs=%+v", del, err, p.prefs)
	}
	if err := p.OnDeactivate(ctx); err != nil {
		t.Fatalf("OnDeactivate failed: %v", err)
	}
}

func makePNGHeaderBytes(w, h uint32) []byte {
	buf := make([]byte, 32)
	copy(buf[:8], []byte{0x89, 'P', 'N', 'G', 0x0d, 0x0a, 0x1a, 0x0a})
	binary.BigEndian.PutUint32(buf[8:12], 13)
	copy(buf[12:16], []byte("IHDR"))
	binary.BigEndian.PutUint32(buf[16:20], w)
	binary.BigEndian.PutUint32(buf[20:24], h)
	return buf
}
