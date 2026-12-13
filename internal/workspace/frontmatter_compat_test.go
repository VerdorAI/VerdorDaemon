package workspace

import "testing"

func TestLegacySkillFrontmatterCompatibility(t *testing.T) {
	// 工作区旧扫描器区分键名大小写，保留引号内空格，并接受未闭合的文件头。
	name, desc := parseSkillFrontmatter("---\nname: ' demo '\nNAME: ignored\ndescription: >-\n  one\n  two")
	if name != " demo " || desc != "one two" {
		t.Fatalf("legacy scanner: %q, %q", name, desc)
	}
}
