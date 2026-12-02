package plugin

import (
	"regexp"
	"strings"

	pluginv1 "github.com/zephyr-agentic/ZephyrDaemon/gen/verdor/plugin/v1"
	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
)

// dangerousAnsiRegex strips terminal escape sequences that could corrupt or escape
// the outer RustTUI screen: alt-screen switches, full clear screen/scrollback,
// terminal reset (RIS), OSC hyperlinks/clipboard/window title sequences, and DCS/APC.
var dangerousAnsiRegex = regexp.MustCompile(
	`\x1b\[\?(?:1049|1047|47)[hl]` + // alt screen buffer toggle
		`|\x1b\[[23]J` + // clear entire screen / scrollback
		`|\x1bc` + // RIS full terminal reset
		`|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)` + // OSC sequences
		`|\x1b[PX^_][^\x1b]*\x1b\\`, // DCS / SOS / PM / APC
)

// SanitizeAnsiFrame removes dangerous escape sequences and enforces the 256 KiB cap.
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

func pluginViewNodeToCore(n *pluginv1.ViewNode) *corev1.PluginViewNode {
	if n == nil {
		return nil
	}
	out := &corev1.PluginViewNode{
		Id:                n.GetId(),
		Kind:              n.GetKind(),
		Label:             n.GetLabel(),
		Text:              n.GetText(),
		Tone:              normalizeSemanticTone(n.GetTone()),
		Surface:           normalizeSemanticSurface(n.GetSurface()),
		StateKey:          n.GetStateKey(),
		VisibleWhen:       n.GetVisibleWhen(),
		DisabledWhen:      n.GetDisabledWhen(),
		ActionId:          n.GetActionId(),
		ActionKind:        n.GetActionKind(),
		ActionPayloadJson: n.GetActionPayloadJson(),
		PropsJson:         n.GetPropsJson(),
	}
	if len(n.GetChildren()) > 0 {
		out.Children = make([]*corev1.PluginViewNode, 0, len(n.GetChildren()))
		for _, ch := range n.GetChildren() {
			out.Children = append(out.Children, pluginViewNodeToCore(ch))
		}
	}
	return out
}

func pluginViewDocToCore(doc *pluginv1.ViewDocument) *corev1.PluginViewDocument {
	if doc == nil {
		return nil
	}
	out := &corev1.PluginViewDocument{
		ViewId:     doc.GetViewId(),
		LayoutHash: doc.GetLayoutHash(),
		DataRev:    doc.GetDataRev(),
		Title:      doc.GetTitle(),
		Subtitle:   doc.GetSubtitle(),
		StateJson:  doc.GetStateJson(),
		Root:       pluginViewNodeToCore(doc.GetRoot()),
	}
	if len(doc.GetFooterActions()) > 0 {
		out.FooterActions = make([]*corev1.PluginViewNode, 0, len(doc.GetFooterActions()))
		for _, act := range doc.GetFooterActions() {
			out.FooterActions = append(out.FooterActions, pluginViewNodeToCore(act))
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
	return out
}

func normalizeSemanticTone(tone string) string {
	switch strings.ToLower(strings.TrimSpace(tone)) {
	case "primary", "muted", "destructive", "amber", "default":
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
	default:
		return corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_SUMMARY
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
