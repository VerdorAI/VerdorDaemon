package github

import (
	"encoding/json"
	"io/fs"
	"regexp"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"
)

var agentSkillSlugRe = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)

func TestEmbeddedUsageHelpSkillSpecAndToolCoverage(t *testing.T) {
	var manifest struct {
		SkillDirs []string `json:"skillDirs"`
	}
	if err := json.Unmarshal(ManifestRaw(), &manifest); err != nil {
		t.Fatalf("unmarshal manifest: %v", err)
	}
	if !slices.Contains(manifest.SkillDirs, "skills") {
		t.Fatalf("expected manifest skillDirs to include \"skills\", got %v", manifest.SkillDirs)
	}

	const skillDirName = "verdor-github-help"
	const skillBaseDir = "skills/" + skillDirName
	const skillRelPath = skillBaseDir + "/SKILL.md"
	raw, err := fs.ReadFile(AssetsFS(), skillRelPath)
	if err != nil {
		t.Fatalf("read embedded %s: %v", skillRelPath, err)
	}
	content := string(raw)
	lines := strings.Split(strings.ReplaceAll(content, "\r\n", "\n"), "\n")
	if len(lines) < 5 || strings.TrimSpace(lines[0]) != "---" {
		t.Fatalf("expected YAML frontmatter at top of %s", skillRelPath)
	}
	if len(lines) > 60 {
		t.Fatalf("expected concise routing SKILL.md (<= 60 lines), got %d lines", len(lines))
	}

	endIdx := -1
	for i := 1; i < len(lines); i++ {
		if strings.TrimSpace(lines[i]) == "---" {
			endIdx = i
			break
		}
	}
	if endIdx < 0 {
		t.Fatalf("missing closing frontmatter delimiter in %s", skillRelPath)
	}

	var nameVal, descVal, titleVal string
	for _, line := range lines[1:endIdx] {
		trimmed := strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(trimmed, "name:"):
			nameVal = strings.TrimSpace(strings.TrimPrefix(trimmed, "name:"))
		case strings.HasPrefix(trimmed, "description:"):
			descVal = strings.TrimSpace(strings.TrimPrefix(trimmed, "description:"))
		case strings.HasPrefix(trimmed, "title:"):
			titleVal = strings.TrimSpace(strings.TrimPrefix(trimmed, "title:"))
		}
	}

	if nameVal != skillDirName || !agentSkillSlugRe.MatchString(nameVal) || len(nameVal) > 64 {
		t.Fatalf("skill name %q must match directory %q and Agent Skills kebab-case spec", nameVal, skillDirName)
	}
	if descVal == "" {
		t.Fatal("skill description must not be empty")
	}
	if runes := utf8.RuneCountInString(descVal); runes > 300 {
		t.Fatalf("skill description exceeds Verdor 300-rune limit (%d runes): %q", runes, descVal)
	}
	if !strings.Contains(descVal, "使用帮助") || !strings.Contains(titleVal, "使用帮助") {
		t.Fatalf("expected skill title/description to reference 使用帮助, title=%q desc=%q", titleVal, descVal)
	}

	// 验证 SKILL.md 渐进披露导航与 references/ 目录中的文件双向一致（无死链、无孤儿参考文件）。
	expectedRefs := []string{
		"references/structured-tools.md",
		"references/gh-proxy.md",
		"references/verdor-workflows.md",
	}
	var corpus strings.Builder
	corpus.WriteString(content)
	for _, refRel := range expectedRefs {
		if !strings.Contains(content, "./"+refRel) {
			t.Errorf("SKILL.md missing link to ./%s", refRel)
		}
		refBytes, rErr := fs.ReadFile(AssetsFS(), skillBaseDir+"/"+refRel)
		if rErr != nil || len(refBytes) == 0 {
			t.Fatalf("expected non-empty embedded reference %s: err=%v", refRel, rErr)
		}
		corpus.WriteByte('\n')
		corpus.Write(refBytes)
	}

	entries, err := fs.ReadDir(AssetsFS(), skillBaseDir+"/references")
	if err != nil {
		t.Fatalf("read embedded references dir: %v", err)
	}
	if len(entries) != len(expectedRefs) {
		t.Fatalf("expected %d reference files, got %d", len(expectedRefs), len(entries))
	}

	// 确保 SKILL.md 与 references/ 合集覆盖插件暴露的全部 15 个工具名，防止工具文档与代码漂移。
	fullText := corpus.String()
	p := NewPlugin()
	for _, td := range p.Tools() {
		qualified := "plugin__" + PluginID + "__" + td.GetName()
		if !strings.Contains(fullText, qualified) {
			t.Errorf("skill documentation missing tool %q", qualified)
		}
	}
}
