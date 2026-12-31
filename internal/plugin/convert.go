package plugin

import (
	"regexp"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出终端帧安全净化入口
// ==============================

// SanitizeAnsiFrame 移除可能破坏宿主终端状态（如切换备用屏幕、全屏清屏、终端重置、
// OSC 超链接/剪贴板/窗口标题及 DCS/APC 序列）的危险转义序列，并限制输出不超过 [MaxTuiFrameBytes]（256 KiB）。
func SanitizeAnsiFrame(s string) string {
	if s == "" {
		return ""
	}
	cleaned := dangerousAnsiRegex.ReplaceAllString(s, "")
	if len(cleaned) > MaxTuiFrameBytes {
		cleaned = cleaned[:MaxTuiFrameBytes]
	}
	return cleaned
}

// ==============================
// 私有危险转义正则与视图/卡片/状态双向转换
// ==============================

// dangerousAnsiRegex 匹配会篡改外层 RustTUI 宿主屏幕的危险 ANSI/OSC/DCS 控制序列。
var dangerousAnsiRegex = regexp.MustCompile(
	`\x1b\[\?(?:1049|1047|47)[hl]` + // 备用屏幕缓冲区切换
		`|\x1b\[[23]J` + // 清空整屏与回滚缓冲区
		`|\x1bc` + // RIS 终端全量重置
		`|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)` + // OSC 序列
		`|\x1b[PX^_][^\x1b]*\x1b\\`, // DCS / SOS / PM / APC 序列
)

func pluginRightSideToCore(m *Manifest, locale string) *corev1.PluginRightSideInfo {
	if m == nil || m.RightSide == nil || !m.HasProvidedAbility(pluginsdk.AbilityUIRightSide) {
		return nil
	}
	sheetEnabled, sheetPolicy, ratio := m.EffectiveSheetConfig()
	title := m.LocalizedRightSideTitle(locale)
	if title == "" {
		title = m.LocalizedDisplayName(locale)
	}
	uiMode := m.RightSide.UIMode
	if uiMode == "" {
		uiMode = "declarative"
	}
	info := &corev1.PluginRightSideInfo{
		Register:          m.RightSide.Register,
		Title:             title,
		Icon:              m.RightSide.Icon,
		UiMode:            uiMode,
		Entry:             m.RightSide.Entry,
		SheetEnabled:      sheetEnabled,
		SheetPolicy:       sheetPolicy,
		DefaultWidthRatio: ratio,
		MobileFallback:    m.RightSide.MobileFallback,
		TuiFallback:       m.RightSide.TuiFallback,
		ChromeMode:        normalizeRightSideChromeMode(m.RightSide.ChromeMode),
		KeepAlive:         m.RightSide.KeepAlive,
	}
	if len(m.RightSide.Views) > 0 {
		info.RegisteredViews = make([]*corev1.PluginRegisteredView, 0, len(m.RightSide.Views))
		for _, v := range m.RightSide.Views {
			slot := strings.ToLower(strings.TrimSpace(v.Slot))
			if slot != "sheet" {
				slot = "compact"
			}
			info.RegisteredViews = append(info.RegisteredViews, &corev1.PluginRegisteredView{
				ViewId:                     strings.TrimSpace(v.ViewID),
				Slot:                       slot,
				Title:                      strings.TrimSpace(v.Title),
				SkeletonKind:               strings.ToLower(strings.TrimSpace(v.SkeletonKind)),
				StaleAfterMs:               v.StaleAfterMs,
				OptimisticTitleTemplate:    v.OptimisticTitleTemplate,
				OptimisticSubtitleTemplate: v.OptimisticSubtitleTemplate,
			})
		}
	}
	info.Activation = pluginSurfaceActivationToCore(m, locale)
	return info
}

func pluginSurfaceActivationToCore(m *Manifest, locale string) *corev1.PluginSurfaceActivationInfo {
	if m == nil || m.RightSide == nil {
		return nil
	}
	act := m.RightSide.Activation
	if act == nil {
		return &corev1.PluginSurfaceActivationInfo{
			Contexts:                 []string{"session"},
			AllowArchivedSession:     proto.Bool(true),
			RequiresDaemonEvaluation: false,
		}
	}
	out := &corev1.PluginSurfaceActivationInfo{
		Contexts:                 act.EffectiveContexts(),
		AllowArchivedSession:     proto.Bool(act.EffectiveAllowArchivedSession()),
		RequiresWorkspace:        act.RequiresWorkspace,
		RequiresGitRepo:          act.RequiresGitRepo,
		GitHostKinds:             append([]string(nil), act.GitHostKinds...),
		AnyWorkspaceFiles:        append([]string(nil), act.AnyWorkspaceFiles...),
		AllWorkspaceFiles:        append([]string(nil), act.AllWorkspaceFiles...),
		RequiredSettings:         append([]string(nil), act.RequiredSettings...),
		RequiredSecrets:          append([]string(nil), act.RequiredSecrets...),
		DynamicCheck:             act.DynamicCheck,
		InactiveHint:             m.LocalizedRightSideInactiveHint(locale),
		InactiveAction:           act.InactiveAction,
		RequiresDaemonEvaluation: act.RequiresDaemonEvaluation(),
	}
	if len(act.AnyOf) > 0 {
		out.AnyOf = make([]*corev1.PluginActivationClause, 0, len(act.AnyOf))
		for _, cl := range act.AnyOf {
			out.AnyOf = append(out.AnyOf, &corev1.PluginActivationClause{
				RequiresWorkspace: cl.RequiresWorkspace,
				RequiresGitRepo:   cl.RequiresGitRepo,
				GitHostKinds:      append([]string(nil), cl.GitHostKinds...),
				AnyWorkspaceFiles: append([]string(nil), cl.AnyWorkspaceFiles...),
				AllWorkspaceFiles: append([]string(nil), cl.AllWorkspaceFiles...),
				RequiredSettings:  append([]string(nil), cl.RequiredSettings...),
				RequiredSecrets:   append([]string(nil), cl.RequiredSecrets...),
			})
		}
	}
	return out
}

func pluginWindowsToCore(m *Manifest, locale string) []*corev1.PluginWindowBlueprintInfo {
	if m == nil || len(m.Windows) == 0 || !m.HasProvidedAbility(pluginsdk.AbilityUIWindow) {
		return nil
	}
	out := make([]*corev1.PluginWindowBlueprintInfo, 0, len(m.Windows))
	for i := range m.Windows {
		bp := &m.Windows[i]
		title := strings.TrimSpace(bp.Title)
		if title == "" {
			title = m.LocalizedDisplayName(locale)
		}
		uiMode := strings.TrimSpace(bp.UIMode)
		if uiMode == "" {
			uiMode = "declarative"
		}
		item := &corev1.PluginWindowBlueprintInfo{
			WindowKey:           bp.WindowKey,
			Preset:              bp.Preset,
			Title:               title,
			Icon:                bp.Icon,
			AutoOpenOnEnable:    bp.AutoOpenOnEnable,
			AllowPopOutFromTab:  bp.AllowPopOutFromTab,
			UiMode:              uiMode,
			Entry:               bp.Entry,
			ViewId:              bp.ViewID,
			StaticViewPath:      bp.StaticViewPath,
			ChromeMode:          bp.ChromeMode,
			DefaultWidth:        bp.DefaultWidth,
			DefaultHeight:       bp.DefaultHeight,
			MinWidth:            bp.MinWidth,
			MinHeight:           bp.MinHeight,
			MaxWidth:            bp.MaxWidth,
			MaxHeight:           bp.MaxHeight,
			Resizable:           bp.EffectiveResizable(),
			AlwaysOnTop:         bp.EffectiveAlwaysOnTop(),
			Transparent:         bp.EffectiveTransparent(),
			ClickThrough:        bp.ClickThrough,
			SnapToEdge:          bp.SnapToEdge,
			ShowOnAllWorkspaces: bp.ShowOnAllWorkspaces,
		}
		if bp.Popover != nil {
			item.Popover = &corev1.PluginWindowPopoverInfo{
				Enabled:   bp.Popover.Enabled,
				ViewId:    bp.Popover.ViewID,
				MaxWidth:  bp.Popover.MaxWidth,
				MaxHeight: bp.Popover.MaxHeight,
			}
		}
		if bp.Mobile != nil {
			item.Mobile = windowPlatformToCore(bp.Mobile)
		}
		if bp.Web != nil {
			item.Web = windowPlatformToCore(bp.Web)
		}
		if bp.Tui != nil {
			item.Tui = windowPlatformToCore(bp.Tui)
		}
		out = append(out, item)
	}
	return out
}

func windowPlatformToCore(cfg *WindowPlatformFallbackConfig) *corev1.PluginWindowPlatformInfo {
	if cfg == nil {
		return nil
	}
	return &corev1.PluginWindowPlatformInfo{
		Mode:            cfg.Mode,
		ViewId:          cfg.ViewID,
		StaticViewPath:  cfg.StaticViewPath,
		LiveCapsuleSync: cfg.LiveCapsuleSync,
	}
}

func pluginWindowSummaryToCore(s *pluginv1.PluginWindowSummary) *corev1.PluginWindowSummary {
	if s == nil {
		return nil
	}
	return &corev1.PluginWindowSummary{
		Tone:            normalizeWindowSummaryTone(s.GetTone()),
		Title:           truncateWindowSummaryText(s.GetTitle(), 40),
		Subtitle:        truncateWindowSummaryText(s.GetSubtitle(), 80),
		BadgeCount:      s.GetBadgeCount(),
		TargetSessionId: strings.TrimSpace(s.GetTargetSessionId()),
	}
}

func coreWindowSummaryToPlugin(s *corev1.PluginWindowSummary) *pluginv1.PluginWindowSummary {
	if s == nil {
		return nil
	}
	return &pluginv1.PluginWindowSummary{
		Tone:            normalizeWindowSummaryTone(s.GetTone()),
		Title:           truncateWindowSummaryText(s.GetTitle(), 40),
		Subtitle:        truncateWindowSummaryText(s.GetSubtitle(), 80),
		BadgeCount:      s.GetBadgeCount(),
		TargetSessionId: strings.TrimSpace(s.GetTargetSessionId()),
	}
}

func truncateWindowSummaryText(raw string, maxRunes int) string {
	trimmed := strings.TrimSpace(raw)
	if maxRunes <= 0 {
		return trimmed
	}
	runes := []rune(trimmed)
	if len(runes) <= maxRunes {
		return trimmed
	}
	return string(runes[:maxRunes])
}

func pluginLinkRulesToCore(rules []LinkRuleConfig) []*corev1.PluginLinkRuleInfo {
	if len(rules) == 0 {
		return nil
	}
	out := make([]*corev1.PluginLinkRuleInfo, 0, len(rules))
	for _, lr := range rules {
		out = append(out, &corev1.PluginLinkRuleInfo{
			Id:                 lr.ID,
			Patterns:           append([]string(nil), lr.Patterns...),
			Icon:               lr.Icon,
			OpenViewIdTemplate: lr.OpenViewIDTemplate,
			OpenSheet:          lr.OpenSheet,
		})
	}
	return out
}

func pluginViewNodeToCore(n *pluginv1.ViewNode) *corev1.PluginViewNode {
	if n == nil {
		return nil
	}
	out := &corev1.PluginViewNode{
		Id:                  n.GetId(),
		Kind:                n.GetKind(),
		Label:               n.GetLabel(),
		Text:                n.GetText(),
		Tone:                normalizeSemanticTone(n.GetTone()),
		Surface:             normalizeSemanticSurface(n.GetSurface()),
		StateKey:            n.GetStateKey(),
		VisibleWhen:         n.GetVisibleWhen(),
		DisabledWhen:        n.GetDisabledWhen(),
		ActionId:            n.GetActionId(),
		ActionKind:          n.GetActionKind(),
		ActionPayloadJson:   n.GetActionPayloadJson(),
		PropsJson:           n.GetPropsJson(),
		ClientOnly:          n.GetClientOnly(),
		LinkTargetId:        n.GetLinkTargetId(),
		OptimisticSheetJson: n.GetOptimisticSheetJson(),
		DataKey:             n.GetDataKey(),
	}
	if len(n.GetChildren()) > 0 {
		out.Children = make([]*corev1.PluginViewNode, 0, len(n.GetChildren()))
		for _, ch := range n.GetChildren() {
			out.Children = append(out.Children, pluginViewNodeToCore(ch))
		}
	}
	return out
}

func coreViewNodeToPlugin(n *corev1.PluginViewNode) *pluginv1.ViewNode {
	if n == nil {
		return nil
	}
	out := &pluginv1.ViewNode{
		Id:                  n.GetId(),
		Kind:                n.GetKind(),
		Label:               n.GetLabel(),
		Text:                n.GetText(),
		Tone:                normalizeSemanticTone(n.GetTone()),
		Surface:             normalizeSemanticSurface(n.GetSurface()),
		StateKey:            n.GetStateKey(),
		VisibleWhen:         n.GetVisibleWhen(),
		DisabledWhen:        n.GetDisabledWhen(),
		ActionId:            n.GetActionId(),
		ActionKind:          n.GetActionKind(),
		ActionPayloadJson:   n.GetActionPayloadJson(),
		PropsJson:           n.GetPropsJson(),
		ClientOnly:          n.GetClientOnly(),
		LinkTargetId:        n.GetLinkTargetId(),
		OptimisticSheetJson: n.GetOptimisticSheetJson(),
		DataKey:             n.GetDataKey(),
	}
	if len(n.GetChildren()) > 0 {
		out.Children = make([]*pluginv1.ViewNode, 0, len(n.GetChildren()))
		for _, ch := range n.GetChildren() {
			out.Children = append(out.Children, coreViewNodeToPlugin(ch))
		}
	}
	return out
}

func pluginViewDocToCore(doc *pluginv1.ViewDocument) *corev1.PluginViewDocument {
	if doc == nil {
		return nil
	}
	out := &corev1.PluginViewDocument{
		ViewId:           doc.GetViewId(),
		LayoutHash:       doc.GetLayoutHash(),
		DataRev:          doc.GetDataRev(),
		Title:            doc.GetTitle(),
		Subtitle:         doc.GetSubtitle(),
		StateJson:        doc.GetStateJson(),
		Root:             pluginViewNodeToCore(doc.GetRoot()),
		ChromeMode:       normalizeDocumentChromeMode(doc.GetChromeMode()),
		StaleAfterMs:     doc.GetStaleAfterMs(),
		RevalidatingHint: doc.GetRevalidatingHint(),
		WindowSummary:    pluginWindowSummaryToCore(doc.GetWindowSummary()),
	}
	if len(doc.GetFooterActions()) > 0 {
		out.FooterActions = make([]*corev1.PluginViewNode, 0, len(doc.GetFooterActions()))
		for _, act := range doc.GetFooterActions() {
			out.FooterActions = append(out.FooterActions, pluginViewNodeToCore(act))
		}
	}
	return out
}

func coreViewDocToPlugin(doc *corev1.PluginViewDocument) *pluginv1.ViewDocument {
	if doc == nil {
		return nil
	}
	out := &pluginv1.ViewDocument{
		ViewId:           doc.GetViewId(),
		LayoutHash:       doc.GetLayoutHash(),
		DataRev:          doc.GetDataRev(),
		Title:            doc.GetTitle(),
		Subtitle:         doc.GetSubtitle(),
		StateJson:        doc.GetStateJson(),
		Root:             coreViewNodeToPlugin(doc.GetRoot()),
		ChromeMode:       normalizeDocumentChromeMode(doc.GetChromeMode()),
		StaleAfterMs:     doc.GetStaleAfterMs(),
		RevalidatingHint: doc.GetRevalidatingHint(),
		WindowSummary:    coreWindowSummaryToPlugin(doc.GetWindowSummary()),
	}
	if len(doc.GetFooterActions()) > 0 {
		out.FooterActions = make([]*pluginv1.ViewNode, 0, len(doc.GetFooterActions()))
		for _, act := range doc.GetFooterActions() {
			out.FooterActions = append(out.FooterActions, coreViewNodeToPlugin(act))
		}
	}
	return out
}

func pluginViewPatchToCore(p *pluginv1.ViewPatch) *corev1.PluginViewPatch {
	if p == nil {
		return nil
	}
	return &corev1.PluginViewPatch{
		DataRev:         p.GetDataRev(),
		TargetNodeId:    p.GetTargetNodeId(),
		Op:              p.GetOp(),
		Path:            p.GetPath(),
		PayloadJson:     p.GetPayloadJson(),
		NextCursor:      p.GetNextCursor(),
		ReplacementNode: pluginViewNodeToCore(p.GetReplacementNode()),
	}
}

func pluginViewPatchesToCore(patches []*pluginv1.ViewPatch) []*corev1.PluginViewPatch {
	if len(patches) == 0 {
		return nil
	}
	out := make([]*corev1.PluginViewPatch, 0, len(patches))
	for _, p := range patches {
		if cp := pluginViewPatchToCore(p); cp != nil {
			out = append(out, cp)
		}
	}
	return out
}

func pluginLinkCardToCore(card *pluginv1.LinkCard) *corev1.LinkCard {
	if card == nil {
		return nil
	}
	out := &corev1.LinkCard{
		Template:          parseLinkCardTemplate(card.GetTemplate()),
		Label:             card.GetLabel(),
		End:               card.GetEnd(),
		Title:             card.GetTitle(),
		Subtitle:          card.GetSubtitle(),
		Body:              card.GetBody(),
		MediaDataUrl:      card.GetMediaDataUrl(),
		MediaWidth:        card.GetMediaWidth(),
		MediaHeight:       card.GetMediaHeight(),
		FooterText:        card.GetFooterText(),
		FooterIconDataUrl: card.GetFooterIconDataUrl(),
		CanonicalUrl:      card.GetCanonicalUrl(),
		OpenViewId:        card.GetOpenViewId(),
		OpenSheet:         card.GetOpenSheet(),
	}
	for _, b := range card.GetBadges() {
		if b == nil {
			continue
		}
		out.Badges = append(out.Badges, &corev1.LinkCardBadge{
			Text: b.GetText(),
			Tone: parseLinkCardTone(b.GetTone()),
			Icon: b.GetIcon(),
		})
	}
	for _, f := range card.GetFields() {
		if f == nil {
			continue
		}
		out.Fields = append(out.Fields, &corev1.LinkCardField{
			Label: f.GetLabel(),
			Value: f.GetValue(),
			Mono:  f.GetMono(),
		})
	}
	if a := card.GetAuthor(); a != nil && (strings.TrimSpace(a.GetName()) != "" || strings.TrimSpace(a.GetAvatarDataUrl()) != "") {
		out.Author = &corev1.LinkCardAuthor{
			Name:          a.GetName(),
			AvatarDataUrl: a.GetAvatarDataUrl(),
		}
	}
	if d := card.GetDiffStats(); d != nil && (d.GetAdditions() > 0 || d.GetDeletions() > 0) {
		out.DiffStats = &corev1.LinkCardDiffStats{
			Additions: d.GetAdditions(),
			Deletions: d.GetDeletions(),
		}
	}
	return out
}

func coreLinkCardToPlugin(card *corev1.LinkCard) *pluginv1.LinkCard {
	if card == nil {
		return nil
	}
	out := &pluginv1.LinkCard{
		Template:          formatLinkCardTemplate(card.GetTemplate()),
		Label:             card.GetLabel(),
		End:               card.GetEnd(),
		Title:             card.GetTitle(),
		Subtitle:          card.GetSubtitle(),
		Body:              card.GetBody(),
		MediaDataUrl:      card.GetMediaDataUrl(),
		MediaWidth:        card.GetMediaWidth(),
		MediaHeight:       card.GetMediaHeight(),
		FooterText:        card.GetFooterText(),
		FooterIconDataUrl: card.GetFooterIconDataUrl(),
		CanonicalUrl:      card.GetCanonicalUrl(),
		OpenViewId:        card.GetOpenViewId(),
		OpenSheet:         card.GetOpenSheet(),
	}
	for _, b := range card.GetBadges() {
		if b == nil {
			continue
		}
		out.Badges = append(out.Badges, &pluginv1.LinkCardBadge{
			Text: b.GetText(),
			Tone: formatLinkCardTone(b.GetTone()),
			Icon: b.GetIcon(),
		})
	}
	for _, f := range card.GetFields() {
		if f == nil {
			continue
		}
		out.Fields = append(out.Fields, &pluginv1.LinkCardField{
			Label: f.GetLabel(),
			Value: f.GetValue(),
			Mono:  f.GetMono(),
		})
	}
	if a := card.GetAuthor(); a != nil && (strings.TrimSpace(a.GetName()) != "" || strings.TrimSpace(a.GetAvatarDataUrl()) != "") {
		out.Author = &pluginv1.LinkCardAuthor{
			Name:          a.GetName(),
			AvatarDataUrl: a.GetAvatarDataUrl(),
		}
	}
	if d := card.GetDiffStats(); d != nil && (d.GetAdditions() > 0 || d.GetDeletions() > 0) {
		out.DiffStats = &pluginv1.LinkCardDiffStats{
			Additions: d.GetAdditions(),
			Deletions: d.GetDeletions(),
		}
	}
	return out
}

func pluginBoardStatusItemToCore(pluginID, pluginDisplayName string, item *pluginv1.BoardStatusItem, sheetEnabled bool) *corev1.PluginBoardStatusItem {
	if item == nil {
		return nil
	}
	openSheet := item.GetOpenSheet()
	if openSheet && !sheetEnabled {
		openSheet = false
	}
	return &corev1.PluginBoardStatusItem{
		PluginId:          pluginID,
		Id:                item.GetId(),
		Label:             item.GetLabel(),
		Value:             item.GetValue(),
		Tone:              normalizeSemanticTone(item.GetTone()),
		Detail:            item.GetDetail(),
		ActionId:          item.GetActionId(),
		PluginDisplayName: pluginDisplayName,
		Lifecycle:         normalizeBoardLifecycle(item.GetLifecycle()),
		TrackSource:       normalizeBoardTrackSource(item.GetTrackSource()),
		CanonicalUrl:      item.GetCanonicalUrl(),
		OpenViewId:        item.GetOpenViewId(),
		OpenSheet:         openSheet,
		Removable:         item.GetRemovable(),
		Icon:              item.GetIcon(),
		UpdatedUnixMs:     item.GetUpdatedUnixMs(),
	}
}

func coreBoardStatusItemToPlugin(item *corev1.PluginBoardStatusItem) *pluginv1.BoardStatusItem {
	if item == nil {
		return nil
	}
	return &pluginv1.BoardStatusItem{
		Id:            item.GetId(),
		Label:         item.GetLabel(),
		Value:         item.GetValue(),
		Tone:          normalizeSemanticTone(item.GetTone()),
		Detail:        item.GetDetail(),
		ActionId:      item.GetActionId(),
		Lifecycle:     normalizeBoardLifecycle(item.GetLifecycle()),
		TrackSource:   normalizeBoardTrackSource(item.GetTrackSource()),
		CanonicalUrl:  item.GetCanonicalUrl(),
		OpenViewId:    item.GetOpenViewId(),
		OpenSheet:     item.GetOpenSheet(),
		Removable:     item.GetRemovable(),
		Icon:          item.GetIcon(),
		UpdatedUnixMs: item.GetUpdatedUnixMs(),
	}
}

func pluginNavigateTargetToCore(t *pluginv1.PluginUiNavigateTarget) *corev1.PluginUiNavigateTarget {
	if t == nil {
		return nil
	}
	return &corev1.PluginUiNavigateTarget{
		Module:       strings.ToLower(strings.TrimSpace(t.GetModule())),
		MountId:      strings.TrimSpace(t.GetMountId()),
		RelativePath: strings.TrimSpace(t.GetRelativePath()),
		Line:         t.GetLine(),
		Staged:       t.GetStaged(),
	}
}

func coreNavigateTargetToPlugin(t *corev1.PluginUiNavigateTarget) *pluginv1.PluginUiNavigateTarget {
	if t == nil {
		return nil
	}
	return &pluginv1.PluginUiNavigateTarget{
		Module:       strings.ToLower(strings.TrimSpace(t.GetModule())),
		MountId:      strings.TrimSpace(t.GetMountId()),
		RelativePath: strings.TrimSpace(t.GetRelativePath()),
		Line:         t.GetLine(),
		Staged:       t.GetStaged(),
	}
}

func normalizeRightSideChromeMode(raw string) string {
	if strings.EqualFold(strings.TrimSpace(raw), "edge") {
		return "edge"
	}
	return "default"
}

func normalizeDocumentChromeMode(raw string) string {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	switch trimmed {
	case "":
		return ""
	case "edge":
		return "edge"
	default:
		return "default"
	}
}

func normalizeBoardLifecycle(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "completed":
		return "completed"
	case "active":
		return "active"
	default:
		return strings.TrimSpace(raw)
	}
}

func normalizeBoardTrackSource(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "manual", "mcp", "ambient":
		return strings.ToLower(strings.TrimSpace(raw))
	default:
		return strings.TrimSpace(raw)
	}
}

func normalizeSemanticTone(tone string) string {
	switch strings.ToLower(strings.TrimSpace(tone)) {
	case "primary", "muted", "destructive", "amber", "default":
		return strings.ToLower(strings.TrimSpace(tone))
	default:
		return "default"
	}
}

// normalizeWindowSummaryTone 规范化 PluginWindowSummary.Tone，显式放行 "done" 语义色调（design/0091），
// 避免被通用 normalizeSemanticTone 误降级为 "default"。
func normalizeWindowSummaryTone(tone string) string {
	switch strings.ToLower(strings.TrimSpace(tone)) {
	case "primary", "muted", "destructive", "amber", "done", "default":
		return strings.ToLower(strings.TrimSpace(tone))
	default:
		return "default"
	}
}

func normalizeSemanticSurface(surface string) string {
	switch strings.ToLower(strings.TrimSpace(surface)) {
	case "base", "card", "elevated":
		return strings.ToLower(strings.TrimSpace(surface))
	default:
		return "base"
	}
}

func parseLinkCardTemplate(raw string) corev1.LinkCardTemplate {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "reference":
		return corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_REFERENCE
	case "media_row":
		return corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_MEDIA_ROW
	case "media_banner":
		return corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_MEDIA_BANNER
	case "grid":
		return corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_GRID
	case "custom_canvas":
		return corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_CUSTOM_CANVAS
	default:
		return corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_SUMMARY
	}
}

func formatLinkCardTemplate(t corev1.LinkCardTemplate) string {
	switch t {
	case corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_REFERENCE:
		return "reference"
	case corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_MEDIA_ROW:
		return "media_row"
	case corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_MEDIA_BANNER:
		return "media_banner"
	case corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_GRID:
		return "grid"
	case corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_CUSTOM_CANVAS:
		return "custom_canvas"
	default:
		return "summary"
	}
}

func parseLinkCardTone(raw string) corev1.LinkCardTone {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "primary":
		return corev1.LinkCardTone_LINK_CARD_TONE_PRIMARY
	case "muted":
		return corev1.LinkCardTone_LINK_CARD_TONE_MUTED
	case "destructive":
		return corev1.LinkCardTone_LINK_CARD_TONE_DESTRUCTIVE
	case "amber":
		return corev1.LinkCardTone_LINK_CARD_TONE_AMBER
	default:
		return corev1.LinkCardTone_LINK_CARD_TONE_DEFAULT
	}
}

func formatLinkCardTone(t corev1.LinkCardTone) string {
	switch t {
	case corev1.LinkCardTone_LINK_CARD_TONE_PRIMARY:
		return "primary"
	case corev1.LinkCardTone_LINK_CARD_TONE_MUTED:
		return "muted"
	case corev1.LinkCardTone_LINK_CARD_TONE_DESTRUCTIVE:
		return "destructive"
	case corev1.LinkCardTone_LINK_CARD_TONE_AMBER:
		return "amber"
	default:
		return "default"
	}
}
