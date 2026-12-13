package skills

import "testing"

func TestSkillFrontmatterExtendedSyntax(t *testing.T) {
	name, desc := parseYAMLFrontmatterLines([]string{"NAME: ' demo '", "Description: >+", "  one", "  two"})
	if name != "demo" || desc != "one two" {
		t.Fatalf("registry parser: %q, %q", name, desc)
	}
}
