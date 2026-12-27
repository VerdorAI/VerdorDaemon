package pet

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 导出声明式视图（GetView）、交互动作（InvokeAction）与切片查询（QueryData）
// ==============================

// GetView 实现 [pluginsdk.ViewProvider]，按 view_id 输出面向四端同源承载的纯声明式 SDUI 文档：
//   - `mascot`（默认）：基于通用 `sprite_sheet` 原语与 `$host.activityState` 绑定，并附带 `window_summary`（#12）；
//   - `mascot-popover`：无头动态活动气泡（展示最高优先级会话摘要与直开装扮面板按钮，绝不伪造敏感审批）；
//   - `wardrobe`：移动端 / Web / CLI 声明式装扮与节奏设置回退视图。
func (p *Plugin) GetView(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.GetViewRequest) (*pluginv1.GetViewResponse, error) {
	p.ensureStorageHydrated(ctx, host)
	loc := resolveLocale(ctx, req.GetLocale())
	viewID := strings.TrimSpace(req.GetViewId())
	if viewID == "" || viewID == "main" {
		viewID = "mascot"
	}

	var doc *pluginv1.ViewDocument
	switch viewID {
	case "mascot-popover":
		doc = p.buildPopoverView(loc)
	case "wardrobe":
		doc = p.buildWardrobeView(loc)
	default:
		doc = p.buildMascotView(ctx, host, loc)
	}

	doc.LayoutHash = pluginsdk.ComputeLayoutHash(doc)
	if req.GetKnownLayoutHash() != "" && req.GetKnownLayoutHash() == doc.LayoutHash &&
		req.GetKnownDataRev() > 0 && req.GetKnownDataRev() == doc.DataRev {
		return &pluginv1.GetViewResponse{NotModified: true}, nil
	}
	return &pluginv1.GetViewResponse{Document: doc}, nil
}

// InvokeAction 实现 [pluginsdk.ViewProvider]，处理装扮面板拉起、外观切换、自定义图集私有存储、
// 缩放/节奏偏好更新、已读确认与互动跳跃动作。
func (p *Plugin) InvokeAction(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	p.ensureStorageHydrated(ctx, host)
	loc := resolveLocale(ctx, req.GetLocale())
	actionID := strings.TrimSpace(req.GetActionId())

	var payload map[string]any
	if raw := strings.TrimSpace(req.GetPayloadJson()); raw != "" {
		_ = json.Unmarshal([]byte(raw), &payload)
	}

	switch actionID {
	case "open_mascot":
		if host != nil {
			resp, err := host.Window().Open(ctx, &pluginv1.OpenPluginWindowRequest{
				WindowKey:     "mascot",
				BlueprintKey:  "mascot",
				Preset:        pluginsdk.WindowPresetOverlay,
				Title:         t(loc, "name", nil),
				UserInitiated: true,
			})
			if err != nil {
				return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
			}
			if !resp.GetOk() {
				return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: resp.GetError().GetMessage()}, nil
			}
		}
		return &pluginv1.InvokeActionResponse{Ok: true, ResultJson: `{"windowKey":"mascot"}`}, nil

	case "close_mascot":
		if host != nil {
			resp, err := host.Window().Close(ctx, "mascot")
			if err != nil {
				return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
			}
			if !resp.GetOk() {
				return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: resp.GetError().GetMessage()}, nil
			}
		}
		return &pluginv1.InvokeActionResponse{Ok: true, ResultJson: `{"windowKey":"mascot","closed":true}`}, nil

	case "open_wardrobe":
		if host != nil {
			resp, err := host.Window().Open(ctx, &pluginv1.OpenPluginWindowRequest{
				WindowKey:     "wardrobe",
				BlueprintKey:  "wardrobe",
				Preset:        pluginsdk.WindowPresetPanel,
				Title:         t(loc, "wardrobe_title", nil),
				UserInitiated: true,
			})
			if err != nil {
				return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
			}
			if !resp.GetOk() {
				return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: resp.GetError().GetMessage()}, nil
			}
		}
		return &pluginv1.InvokeActionResponse{Ok: true, ResultJson: `{"windowKey":"wardrobe"}`}, nil

	case "close_wardrobe":
		if host != nil {
			resp, err := host.Window().Close(ctx, "wardrobe")
			if err != nil {
				return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
			}
			if !resp.GetOk() {
				return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: resp.GetError().GetMessage()}, nil
			}
		}
		return &pluginv1.InvokeActionResponse{Ok: true, ResultJson: `{"windowKey":"wardrobe","closed":true}`}, nil

	case "select_appearance":
		targetID := strings.TrimSpace(extractStringField(payload, "appearanceId", "id"))
		if !p.hasAppearance(targetID) {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "errors.appearance_not_found", nil)}, nil
		}
		p.mu.Lock()
		p.prefs.ActiveAppearanceID = targetID
		nextPrefs := p.prefs
		p.mu.Unlock()
		if err := p.persistPrefs(ctx, host, nextPrefs); err != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
		}
		p.notifyViewsRefreshed(ctx, host)
		return &pluginv1.InvokeActionResponse{
			Ok:              true,
			UpdatedDocument: p.buildWardrobeView(loc),
		}, nil

	case "register_appearance":
		name := strings.TrimSpace(extractStringField(payload, "name", "displayName"))
		if name == "" {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "errors.invalid_name", nil)}, nil
		}
		id := strings.TrimSpace(extractStringField(payload, "id"))
		nowMs := p.currentTime().UnixMilli()
		if id == "" {
			id = fmt.Sprintf("codex-%d", nowMs)
		}
		imgW := uint32(0)
		imgH := uint32(0)
		if v, ok := payload["imageWidth"].(float64); ok && v > 0 {
			imgW = uint32(v)
		}
		if v, ok := payload["imageHeight"].(float64); ok && v > 0 {
			imgH = uint32(v)
		}
		spriteVer := 2
		rows := 11
		switch {
		case imgW == 1536 && imgH == 1872:
			spriteVer, rows = 1, 9
		case imgW == 1536 && imgH == 2288:
			spriteVer, rows = 2, 11
		default:
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "errors.invalid_image", nil)}, nil
		}
		imgFmt := strings.ToLower(strings.TrimSpace(extractStringField(payload, "imageFormat")))
		if imgFmt != "png" && imgFmt != "webp" {
			imgFmt = "webp"
		}
		desc := strings.TrimSpace(extractStringField(payload, "description"))
		meta := CustomAppearanceMeta{
			ID:            id,
			Name:          name,
			Description:   desc,
			SpriteVersion: spriteVer,
			ImageFormat:   imgFmt,
			ImageWidth:    imgW,
			ImageHeight:   imgH,
			Rows:          rows,
			StorageMode:   "indexeddb",
			CreatedUnixMs: nowMs,
		}
		p.mu.Lock()
		replaced := false
		for i := range p.customAppearances {
			if p.customAppearances[i].ID == id {
				p.customAppearances[i] = meta
				replaced = true
				break
			}
		}
		if !replaced {
			if len(p.customAppearances) >= maxCustomAppearances {
				p.mu.Unlock()
				return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "errors.too_many_appearances", nil)}, nil
			}
			p.customAppearances = append(p.customAppearances, meta)
		}
		listCopy := append([]CustomAppearanceMeta(nil), p.customAppearances...)
		p.prefs.ActiveAppearanceID = id
		nextPrefs := p.prefs
		p.mu.Unlock()
		if err := p.persistCustomAppearancesIndex(ctx, host, listCopy); err != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
		}
		_ = p.persistPrefs(ctx, host, nextPrefs)
		p.notifyViewsRefreshed(ctx, host)
		resRaw, _ := json.Marshal(meta)
		return &pluginv1.InvokeActionResponse{
			Ok:              true,
			ResultJson:      string(resRaw),
			UpdatedDocument: p.buildWardrobeView(loc),
		}, nil

	case "save_custom_appearance":
		name := strings.TrimSpace(extractStringField(payload, "name"))
		if name == "" {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "errors.invalid_name", nil)}, nil
		}
		rawData := extractStringField(payload, "dataUrl", "imageBase64", "data")
		cleanB64, spriteVer, rows, imgFmt, imgW, imgH, err := decodeAndValidateSpriteBase64(rawData)
		if err != nil {
			msgKey := "errors.invalid_image"
			if strings.Contains(err.Error(), "size") {
				msgKey = "errors.image_too_large"
			}
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, msgKey, nil)}, nil
		}
		p.mu.Lock()
		count := len(p.customAppearances)
		p.mu.Unlock()
		if count >= maxCustomAppearances {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "errors.too_many_appearances", nil)}, nil
		}

		nowMs := p.currentTime().UnixMilli()
		id := fmt.Sprintf("custom-%d", nowMs)
		chunkCount, err := p.saveAppearanceChunks(ctx, host, id, cleanB64)
		if err != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
		}
		meta := CustomAppearanceMeta{
			ID:            id,
			Name:          name,
			SpriteVersion: spriteVer,
			ImageFormat:   imgFmt,
			ImageWidth:    imgW,
			ImageHeight:   imgH,
			Rows:          rows,
			ChunkCount:    chunkCount,
			StorageMode:   "storage_chunks",
			CreatedUnixMs: nowMs,
		}
		p.mu.Lock()
		p.customAppearances = append(p.customAppearances, meta)
		listCopy := append([]CustomAppearanceMeta(nil), p.customAppearances...)
		p.prefs.ActiveAppearanceID = id
		nextPrefs := p.prefs
		p.mu.Unlock()

		if err := p.persistCustomAppearancesIndex(ctx, host, listCopy); err != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
		}
		_ = p.persistPrefs(ctx, host, nextPrefs)
		p.notifyViewsRefreshed(ctx, host)
		resRaw, _ := json.Marshal(meta)
		return &pluginv1.InvokeActionResponse{
			Ok:              true,
			ResultJson:      string(resRaw),
			UpdatedDocument: p.buildWardrobeView(loc),
		}, nil

	case "delete_custom_appearance":
		targetID := strings.TrimSpace(extractStringField(payload, "appearanceId", "id"))
		var removed *CustomAppearanceMeta
		p.mu.Lock()
		filtered := make([]CustomAppearanceMeta, 0, len(p.customAppearances))
		for _, item := range p.customAppearances {
			if item.ID == targetID {
				cp := item
				removed = &cp
				continue
			}
			filtered = append(filtered, item)
		}
		if removed != nil {
			p.customAppearances = filtered
			if p.prefs.ActiveAppearanceID == targetID {
				if len(filtered) > 0 {
					p.prefs.ActiveAppearanceID = filtered[0].ID
				} else {
					p.prefs.ActiveAppearanceID = ""
				}
			}
		}
		listCopy := append([]CustomAppearanceMeta(nil), p.customAppearances...)
		nextPrefs := p.prefs
		p.mu.Unlock()

		if removed == nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "errors.appearance_not_found", nil)}, nil
		}
		p.deleteAppearanceChunks(ctx, host, *removed)
		_ = p.persistCustomAppearancesIndex(ctx, host, listCopy)
		_ = p.persistPrefs(ctx, host, nextPrefs)
		p.notifyViewsRefreshed(ctx, host)
		return &pluginv1.InvokeActionResponse{
			Ok:              true,
			UpdatedDocument: p.buildWardrobeView(loc),
		}, nil

	case "update_prefs":
		p.mu.Lock()
		next := p.prefs
		if v, ok := payload["scale"].(float64); ok && v > 0 {
			next.Scale = v
		}
		if r := extractStringField(payload, "rhythmMode", "rhythm_mode"); r != "" {
			next.RhythmMode = r
		}
		next = normalizePrefs(next)
		p.prefs = next
		p.mu.Unlock()
		if err := p.persistPrefs(ctx, host, next); err != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
		}
		p.notifyViewsRefreshed(ctx, host)
		return &pluginv1.InvokeActionResponse{
			Ok:              true,
			UpdatedDocument: p.buildWardrobeView(loc),
		}, nil

	case "acknowledge_session", "focus_session":
		sid := strings.TrimSpace(extractStringField(payload, "sessionId", "session_id"))
		p.mu.Lock()
		if sid != "" {
			if cur := p.sessions[sid]; cur != nil && (cur.state == StateReview || cur.state == StateFailed) {
				delete(p.sessions, sid)
			}
		}
		p.mu.Unlock()
		p.notifyViewsRefreshed(ctx, host)
		return &pluginv1.InvokeActionResponse{
			Ok:              true,
			ResultJson:      fmt.Sprintf(`{"sessionId":%q}`, sid),
			UpdatedDocument: p.buildPopoverView(loc),
		}, nil

	case "trigger_jump":
		seq := p.jumpSeq.Add(1)
		p.notifyViewsRefreshed(ctx, host)
		return &pluginv1.InvokeActionResponse{
			Ok:         true,
			ResultJson: fmt.Sprintf(`{"jumpSeq":%d}`, seq),
		}, nil

	default:
		return &pluginv1.InvokeActionResponse{
			Ok:           false,
			ErrorMessage: fmt.Sprintf("unknown action %q", actionID),
		}, nil
	}
}

// QueryData 实现 [pluginsdk.DataQueryProvider]，向桌面端 `overlay.html` 与 `wardrobe.html`
// 提供带 ETag 304 协商的运行状态快照（`state`）及私有自定义图集加载（`appearance:<id>`）。
func (p *Plugin) QueryData(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.QueryDataRequest) (*pluginv1.QueryDataResponse, error) {
	p.ensureStorageHydrated(ctx, host)
	loc := resolveLocale(ctx, req.GetLocale())
	dataKey := strings.TrimSpace(req.GetDataKey())

	if dataKey == "windows" {
		if host == nil {
			return &pluginv1.QueryDataResponse{PayloadJson: `{"windows":[]}`}, nil
		}
		listResp, err := host.Window().List(ctx)
		if err != nil {
			return &pluginv1.QueryDataResponse{ErrorMessage: err.Error()}, nil
		}
		items := make([]map[string]any, 0, len(listResp.GetWindows()))
		for _, w := range listResp.GetWindows() {
			items = append(items, map[string]any{
				"windowKey":   w.GetWindowKey(),
				"preset":      w.GetPreset(),
				"visible":     w.GetVisible(),
				"focused":     w.GetFocused(),
				"alwaysOnTop": w.GetAlwaysOnTop(),
			})
		}
		raw, _ := json.Marshal(map[string]any{"windows": items})
		return &pluginv1.QueryDataResponse{PayloadJson: string(raw)}, nil
	}

	if after, ok := strings.CutPrefix(dataKey, "appearance:"); ok {
		targetID := strings.TrimSpace(after)
		meta, found := p.findCustomAppearance(targetID)
		if !found {
			return &pluginv1.QueryDataResponse{ErrorMessage: t(loc, "errors.appearance_not_found", nil)}, nil
		}
		etag := fmt.Sprintf(`"pet-app-%s-%d"`, meta.ID, meta.CreatedUnixMs)
		if req.GetKnownEtag() == etag {
			return &pluginv1.QueryDataResponse{NotModified: true, Etag: etag}, nil
		}
		if meta.ChunkCount <= 0 {
			raw, _ := json.Marshal(meta)
			return &pluginv1.QueryDataResponse{Etag: etag, PayloadJson: string(raw)}, nil
		}
		dataURL, err := p.loadAppearanceDataURL(ctx, host, meta)
		if err != nil {
			return &pluginv1.QueryDataResponse{ErrorMessage: err.Error()}, nil
		}
		raw, _ := json.Marshal(map[string]any{
			"id":            meta.ID,
			"name":          meta.Name,
			"description":   meta.Description,
			"spriteVersion": meta.SpriteVersion,
			"rows":          meta.Rows,
			"dataUrl":       dataURL,
		})
		return &pluginv1.QueryDataResponse{
			Etag:        etag,
			PayloadJson: string(raw),
		}, nil
	}

	rev := p.dataRev.Load()
	etag := fmt.Sprintf(`"pet-state-%d"`, rev)
	if req.GetKnownEtag() == etag {
		return &pluginv1.QueryDataResponse{NotModified: true, Etag: etag, StaleAfterMs: 3000}, nil
	}

	summary := p.CurrentSummary(loc)
	p.mu.Lock()
	prefs := p.prefs
	customs := append([]CustomAppearanceMeta(nil), p.customAppearances...)
	p.mu.Unlock()

	appearances := make([]map[string]any, 0, len(customs))
	for _, c := range customs {
		appearances = append(appearances, map[string]any{
			"id":            c.ID,
			"name":          c.Name,
			"description":   c.Description,
			"builtin":       false,
			"spriteVersion": c.SpriteVersion,
			"rows":          c.Rows,
			"imageWidth":    c.ImageWidth,
			"imageHeight":   c.ImageHeight,
			"storageMode":   c.StorageMode,
		})
	}

	payload, _ := json.Marshal(map[string]any{
		"activity":    summary,
		"prefs":       prefs,
		"appearances": appearances,
		"jumpSeq":     p.jumpSeq.Load(),
	})
	return &pluginv1.QueryDataResponse{
		Etag:         etag,
		PayloadJson:  string(payload),
		StaleAfterMs: 3000,
	}, nil
}

// ==============================
// 私有声明式视图构建与同步刷新辅助
// ==============================

func (p *Plugin) buildMascotView(ctx context.Context, host *pluginsdk.HostClient, locale string) *pluginv1.ViewDocument {
	summary := p.CurrentSummary(locale)
	p.mu.Lock()
	prefs := p.prefs
	var activeMeta *CustomAppearanceMeta
	for i := range p.customAppearances {
		if p.customAppearances[i].ID == prefs.ActiveAppearanceID {
			cp := p.customAppearances[i]
			activeMeta = &cp
			break
		}
	}
	if activeMeta == nil && len(p.customAppearances) > 0 {
		cp := p.customAppearances[0]
		activeMeta = &cp
	}
	p.mu.Unlock()

	maxCycles := 3
	if prefs.RhythmMode == RhythmLively {
		maxCycles = 0
	}

	assetPath := ""
	spriteVer := 2
	rows := 11
	if activeMeta != nil {
		if activeMeta.SpriteVersion > 0 {
			spriteVer = activeMeta.SpriteVersion
		}
		if activeMeta.Rows > 0 {
			rows = activeMeta.Rows
		}
		if activeMeta.ChunkCount > 0 {
			if dataURL, err := p.loadAppearanceDataURL(ctx, host, *activeMeta); err == nil {
				assetPath = dataURL
			}
		}
	}
	props := buildMascotSpriteProps(assetPath, spriteVer, rows, maxCycles)
	propsRaw, _ := json.Marshal(props)
	stateRaw, _ := json.Marshal(map[string]any{
		"activityState": summary.State,
		"scale":         prefs.Scale,
		"rhythmMode":    prefs.RhythmMode,
		"appearanceId":  prefs.ActiveAppearanceID,
		"jumpSeq":       p.jumpSeq.Load(),
	})

	doc := &pluginv1.ViewDocument{
		ViewId:        "mascot",
		DataRev:       p.dataRev.Load(),
		Title:         t(locale, "name", nil),
		Subtitle:      summary.Title,
		StateJson:     string(stateRaw),
		WindowSummary: summary.WindowSummary,
		Root: &pluginv1.ViewNode{
			Id:        "mascot-sprite",
			Kind:      "sprite_sheet",
			Label:     t(locale, "name", nil),
			Tone:      summary.Tone,
			PropsJson: string(propsRaw),
		},
	}
	doc.LayoutHash = pluginsdk.ComputeLayoutHash(doc)
	return doc
}

func (p *Plugin) buildPopoverView(locale string) *pluginv1.ViewDocument {
	summary := p.CurrentSummary(locale)
	children := []*pluginv1.ViewNode{
		{
			Id:    "popover-badge",
			Kind:  "badge",
			Label: summary.Title,
			Tone:  summary.Tone,
		},
		{
			Id:   "popover-sub",
			Kind: "text",
			Text: summary.Subtitle,
			Tone: "muted",
		},
	}

	if len(summary.ActiveItems) == 0 {
		children = append(children, &pluginv1.ViewNode{
			Id:   "popover-empty",
			Kind: "text",
			Text: t(locale, "popover.empty", nil),
			Tone: "muted",
		})
	} else {
		for idx, item := range summary.ActiveItems {
			if idx >= 3 {
				break
			}
			label := item.Title
			if label == "" {
				label = item.SessionID
			}
			children = append(children, &pluginv1.ViewNode{
				Id:    fmt.Sprintf("popover-item-%d", idx),
				Kind:  "badge",
				Label: label,
				Tone:  item.Tone,
			})
		}
	}

	footer := []*pluginv1.ViewNode{
		{
			Id:                "btn-open-wardrobe",
			Kind:              "button",
			Label:             t(locale, "popover.open_wardrobe", nil),
			Tone:              "primary",
			ActionId:          "open_wardrobe",
			ActionKind:        "open_window",
			ActionPayloadJson: `{"windowKey":"wardrobe","preset":"panel"}`,
		},
	}
	if summary.TargetSessionID != "" && (summary.State == StateReview || summary.State == StateFailed) {
		payloadRaw, _ := json.Marshal(map[string]string{"sessionId": summary.TargetSessionID})
		footer = append([]*pluginv1.ViewNode{{
			Id:                "btn-ack-session",
			Kind:              "button",
			Label:             t(locale, "popover.mark_read", nil),
			Tone:              "default",
			ActionId:          "acknowledge_session",
			ActionPayloadJson: string(payloadRaw),
		}}, footer...)
	}

	doc := &pluginv1.ViewDocument{
		ViewId:        "mascot-popover",
		DataRev:       p.dataRev.Load(),
		Title:         t(locale, "popover.title", nil),
		Subtitle:      summary.Title,
		WindowSummary: summary.WindowSummary,
		Root: &pluginv1.ViewNode{
			Id:       "popover-root",
			Kind:     "stack",
			Children: children,
		},
		FooterActions: footer,
	}
	doc.LayoutHash = pluginsdk.ComputeLayoutHash(doc)
	return doc
}

func (p *Plugin) buildWardrobeView(locale string) *pluginv1.ViewDocument {
	p.mu.Lock()
	prefs := p.prefs
	customs := append([]CustomAppearanceMeta(nil), p.customAppearances...)
	p.mu.Unlock()

	appChildren := make([]*pluginv1.ViewNode, 0, max(1, len(customs)))
	if len(customs) == 0 {
		appChildren = append(appChildren, &pluginv1.ViewNode{
			Id:   "app-empty",
			Kind: "text",
			Text: t(locale, "wardrobe.empty_appearances", nil),
			Tone: "muted",
		})
	} else {
		for _, c := range customs {
			appChildren = append(appChildren, buildAppearanceRowNode(locale, c.ID, c.Name, false, prefs.ActiveAppearanceID == c.ID))
		}
	}

	scaleRow := &pluginv1.ViewNode{
		Id:   "wardrobe-scales",
		Kind: "row",
		Children: []*pluginv1.ViewNode{
			{Id: "scale-sm", Kind: "button", Label: t(locale, "wardrobe.scale_small", nil), ActionId: "update_prefs", ActionPayloadJson: `{"scale":0.85}`},
			{Id: "scale-md", Kind: "button", Label: t(locale, "wardrobe.scale_medium", nil), ActionId: "update_prefs", ActionPayloadJson: `{"scale":1.0}`},
			{Id: "scale-lg", Kind: "button", Label: t(locale, "wardrobe.scale_large", nil), ActionId: "update_prefs", ActionPayloadJson: `{"scale":1.25}`},
		},
	}

	rhythmRow := &pluginv1.ViewNode{
		Id:   "wardrobe-rhythm",
		Kind: "row",
		Children: []*pluginv1.ViewNode{
			{Id: "rhythm-settle", Kind: "button", Label: t(locale, "wardrobe.rhythm_settle", nil), ActionId: "update_prefs", ActionPayloadJson: `{"rhythmMode":"settle"}`},
			{Id: "rhythm-lively", Kind: "button", Label: t(locale, "wardrobe.rhythm_lively", nil), ActionId: "update_prefs", ActionPayloadJson: `{"rhythmMode":"lively"}`},
		},
	}

	stateRaw, _ := json.Marshal(prefs)
	doc := &pluginv1.ViewDocument{
		ViewId:    "wardrobe",
		DataRev:   p.dataRev.Load(),
		Title:     t(locale, "wardrobe_title", nil),
		Subtitle:  t(locale, "wardrobe_subtitle", nil),
		StateJson: string(stateRaw),
		Root: &pluginv1.ViewNode{
			Id:   "wardrobe-root",
			Kind: "stack",
			Children: []*pluginv1.ViewNode{
				{Id: "sec-appearances", Kind: "section", Label: t(locale, "wardrobe.section_appearances", nil), Children: appChildren},
				{Id: "sec-prefs", Kind: "section", Label: t(locale, "wardrobe.section_prefs", nil), Children: []*pluginv1.ViewNode{scaleRow, rhythmRow}},
			},
		},
		FooterActions: []*pluginv1.ViewNode{
			{
				Id:       "btn-jump",
				Kind:     "button",
				Label:    t(locale, "wardrobe.trigger_jump", nil),
				Tone:     "primary",
				ActionId: "trigger_jump",
			},
		},
	}
	doc.LayoutHash = pluginsdk.ComputeLayoutHash(doc)
	return doc
}

func buildAppearanceRowNode(locale, id, name string, isBuiltin, active bool) *pluginv1.ViewNode {
	badge := t(locale, "wardrobe.custom_badge", nil)
	if isBuiltin {
		badge = t(locale, "wardrobe.builtin_badge", nil)
	}
	btnLabel := t(locale, "wardrobe.use_this", nil)
	tone := "default"
	if active {
		btnLabel = t(locale, "wardrobe.in_use", nil)
		tone = "primary"
	}
	selPayload, _ := json.Marshal(map[string]string{"appearanceId": id})
	children := []*pluginv1.ViewNode{
		{Id: "app-label-" + id, Kind: "text", Text: name},
		{Id: "app-badge-" + id, Kind: "badge", Label: badge, Tone: "muted"},
		{Id: "app-select-" + id, Kind: "button", Label: btnLabel, Tone: tone, ActionId: "select_appearance", ActionPayloadJson: string(selPayload)},
	}
	if !isBuiltin {
		children = append(children, &pluginv1.ViewNode{
			Id:                "app-del-" + id,
			Kind:              "button",
			Label:             t(locale, "wardrobe.delete_this", nil),
			Tone:              "destructive",
			ActionId:          "delete_custom_appearance",
			ActionPayloadJson: string(selPayload),
		})
	}
	return &pluginv1.ViewNode{
		Id:       "app-row-" + id,
		Kind:     "row",
		Children: children,
	}
}

func (p *Plugin) hasAppearance(id string) bool {
	if strings.TrimSpace(id) == "" {
		return false
	}
	_, ok := p.findCustomAppearance(id)
	return ok
}

func (p *Plugin) findCustomAppearance(id string) (CustomAppearanceMeta, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.customAppearances {
		if c.ID == id {
			return c, true
		}
	}
	return CustomAppearanceMeta{}, false
}

func (p *Plugin) notifyViewsRefreshed(ctx context.Context, host *pluginsdk.HostClient) {
	p.dataRev.Add(1)
	if host == nil {
		return
	}
	summary := p.CurrentSummary(resolveLocale(ctx, ""))
	_, _ = host.Window().Update(ctx, &pluginv1.UpdatePluginWindowRequest{
		WindowKey:   "mascot",
		Summary:     summary.WindowSummary,
		RefreshView: true,
	})
	_ = host.EmitUiEffect(ctx, &pluginv1.EmitUiEffectRequest{
		ViewId:      "mascot",
		RefreshView: true,
	})
}

func buildMascotSpriteProps(assetPath string, version, rows, maxCycles int) map[string]any {
	makeTrack := func(row, frames int, durations []int, settle bool) map[string]any {
		tr := map[string]any{"row": row, "frames": frames, "durationsMs": durations, "loop": true}
		if settle && maxCycles > 0 {
			tr["maxCycles"] = maxCycles
			tr["fallbackTrack"] = "idle-slow"
		}
		return tr
	}
	idleDurations := []int{280, 110, 110, 140, 140, 320}
	runDurations := []int{120, 120, 120, 120, 120, 120, 120, 220}
	props := map[string]any{
		"assetPath":     assetPath,
		"spriteVersion": version,
		"columns":       8,
		"rows":          rows,
		"cellWidth":     192,
		"cellHeight":    208,
		"pixelated":     true,
		"defaultTrack":  "idle-slow",
		"tracks": map[string]any{
			"idle":          map[string]any{"row": 0, "frames": 6, "durationsMs": idleDurations, "loop": true, "durationScale": 1},
			"idle-slow":     map[string]any{"row": 0, "frames": 6, "durationsMs": idleDurations, "loop": true, "durationScale": 6},
			"running-right": makeTrack(1, 8, runDurations, false),
			"running-left":  makeTrack(2, 8, runDurations, false),
			"waving":        makeTrack(3, 4, []int{140, 140, 140, 280}, true),
			"jumping":       makeTrack(4, 5, []int{140, 140, 140, 140, 280}, true),
			"failed":        makeTrack(5, 8, []int{140, 140, 140, 140, 140, 140, 140, 240}, true),
			"waiting":       makeTrack(6, 6, []int{150, 150, 150, 150, 150, 260}, true),
			"running":       makeTrack(7, 6, []int{120, 120, 120, 120, 120, 220}, true),
			"review":        makeTrack(8, 6, []int{150, 150, 150, 150, 150, 280}, true),
		},
		"trackBinding": map[string]any{
			"stateKey":     "$host.activityState",
			"defaultTrack": "idle-slow",
			"trackMap": map[string]string{
				"waiting": "waiting",
				"failed":  "failed",
				"review":  "review",
				"running": "running",
				"idle":    "idle-slow",
			},
		},
		"dragOverrideTracks": map[string]any{
			"left":        "running-left",
			"right":       "running-right",
			"thresholdPx": 4,
		},
	}
	if version >= 2 && rows >= 11 {
		sectors := make([]map[string]any, 16)
		for i := range 16 {
			row := 9
			col := i
			if i >= 8 {
				row = 10
				col = i - 8
			}
			sectors[i] = map[string]any{"index": i, "angleDeg": float64(i) * 22.5, "row": row, "col": col}
		}
		props["pointerAngleTrack"] = map[string]any{
			"enabled":       true,
			"sectorCount":   16,
			"sectorStepDeg": 22.5,
			"deadzonePx":    1,
			"deadzoneTrack": "idle-slow",
			"fallbackTrack": "idle-slow",
			"sectors":       sectors,
		}
	}
	return props
}
