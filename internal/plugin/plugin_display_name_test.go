package plugin

import "testing"

func TestResolveLanguageNeutralPluginDisplayName(t *testing.T) {
	t.Parallel()

	// 1. 跨语言同名品牌（如 "GitHub"）应保留原 DisplayName。
	sameBrand := &Manifest{
		ID:          "verdor-github",
		DisplayName: "GitHub",
		I18n: map[string]ManifestI18n{
			"zh-CN": {DisplayName: "GitHub", Description: "GitHub 协作"},
			"en-US": {DisplayName: "GitHub", Description: "GitHub collaboration"},
		},
	}
	if got := resolveLanguageNeutralPluginDisplayName(sameBrand); got != "GitHub" {
		t.Fatalf("same brand displayName = %q, want GitHub", got)
	}

	// 2. 多语言声明了不同 displayName -> 必须回退语言无关的 manifest.ID，避免单一语种写死落盘 SQLite。
	multiLang := &Manifest{
		ID:          "acme-notes",
		DisplayName: "Acme Notes",
		I18n: map[string]ManifestI18n{
			"zh-CN": {DisplayName: "阿克米笔记"},
			"en-US": {DisplayName: "Acme Notes"},
		},
	}
	if got := resolveLanguageNeutralPluginDisplayName(multiLang); got != "acme-notes" {
		t.Fatalf("localized displayName must fall back to manifest.ID, got %q", got)
	}

	// 3. 仅覆盖 description（未覆盖 displayName）保留 DisplayName。
	descOnly := &Manifest{
		ID:          "linear-sync",
		DisplayName: "Linear",
		I18n: map[string]ManifestI18n{
			"zh-CN": {Description: "同步 Linear 议题"},
		},
	}
	if got := resolveLanguageNeutralPluginDisplayName(descOnly); got != "Linear" {
		t.Fatalf("desc-only i18n displayName = %q, want Linear", got)
	}

	// 4. 空 DisplayName 回退为 manifest.ID。
	blank := &Manifest{ID: "plain-tool"}
	if got := resolveLanguageNeutralPluginDisplayName(blank); got != "plain-tool" {
		t.Fatalf("blank displayName = %q, want plain-tool", got)
	}
}
