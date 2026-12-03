package preview_test

import (
	"context"
	"fmt"
	"net/url"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/preview"
)

func ExampleValidatePreviewableWebURL() {
	for _, raw := range []string{
		"https://verdor.dev/docs",
		"http://127.0.0.1:8080/",
		"https://user:pass@example.com/",
	} {
		_, err := preview.ValidatePreviewableWebURL(raw)
		fmt.Printf("%s -> ok=%v\n", raw, err == nil)
	}

	// Output:
	// https://verdor.dev/docs -> ok=true
	// http://127.0.0.1:8080/ -> ok=false
	// https://user:pass@example.com/ -> ok=false
}

func ExampleParseHTMLHead() {
	base, _ := url.Parse("https://docs.example.com/guide/start.html")
	htmlDoc := []byte(`<html><head>
		<meta property="og:title" content="Verdor Preview Guide">
		<meta name="description" content="SSRF-safe link cards">
		<meta property="og:image" content="/assets/cover.png">
	</head><body><title>Ignored</title></body></html>`)

	meta := preview.ParseHTMLHead(htmlDoc, base)
	fmt.Printf("title=%s image=%s\n", meta.Title, meta.ImageURL)

	// Output:
	// title=Verdor Preview Guide image=https://docs.example.com/assets/cover.png
}

func ExampleSanitizeLinkCard() {
	card := &corev1.LinkCard{
		Template:     corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_MEDIA_BANNER,
		Title:        "  Link   Card   Title  ",
		MediaDataUrl: "data:image/svg+xml;base64,PHN2Zz4=",
	}
	preview.SanitizeLinkCard(card)
	fmt.Printf("template=%s title=%s media=%q\n", card.GetTemplate(), card.GetTitle(), card.GetMediaDataUrl())

	// Output:
	// template=LINK_CARD_TEMPLATE_SUMMARY title=Link Card Title media=""
}

func ExampleService_PreviewLink() {
	svc := preview.NewService(preview.WithBuiltinWebEnrichment(false))
	resp, err := svc.PreviewLink(context.Background(), &corev1.PreviewLinkRequest{
		Url: "https://github.com/verdor-dev/verdor/pull/142",
	})
	if err != nil {
		fmt.Println("err:", err)
		return
	}
	fmt.Printf("ok=%v source=%s title=%s\n", resp.GetOk(), resp.GetSource(), resp.GetCard().GetTitle())

	// Output:
	// ok=true source=PREVIEW_LINK_SOURCE_BUILTIN title=Pull Request #142
}
