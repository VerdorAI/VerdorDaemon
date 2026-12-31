package nativetool

import (
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

func TestCatalogCountsAndAliases(t *testing.T) {
	specs := AllSpecs()
	if got := len(specs); got != 64 {
		t.Fatalf("expected 64 first-party built-in tools in catalog, got %d", got)
	}

	legacyCount := 0
	domainCounts := make(map[corev1.NativeToolDomain]int)
	for _, spec := range specs {
		if spec.Domain == corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_UNSPECIFIED {
			t.Errorf("tool %q has unspecified domain", spec.CanonicalName)
		}
		if spec.Action == "" {
			t.Errorf("tool %q has empty action", spec.CanonicalName)
		}
		domainCounts[spec.Domain]++
		if spec.LegacyNoPrefix {
			legacyCount++
		}
		if err := ValidateBuiltinRegistration(spec.CanonicalName); err != nil {
			t.Errorf("registered tool %q failed validation: %v", spec.CanonicalName, err)
		}
	}

	if legacyCount != 17 {
		t.Fatalf("expected 17 legacy no-prefix built-in tools, got %d", legacyCount)
	}

	wantDomainCounts := map[corev1.NativeToolDomain]int{
		corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_BROWSER:         21,
		corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_ARTIFACT:        10,
		corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_COMMENT:         3,
		corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_COMPUTER:        7,
		corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SUBSESSION:      8,
		corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_WORKSPACE_MOUNT: 2,
		corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_AUTOMATION:      7,
		corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SKILL:           2,
		corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SESSION_META:    3,
		corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_QUICK_SHELL:     1,
	}
	for dom, want := range wantDomainCounts {
		if got := domainCounts[dom]; got != want {
			t.Errorf("domain %v count = %d, want %d", dom, got, want)
		}
	}

	// 验证内生 Bamboo 历史别名 propose_project_rename 正确映射至规范名
	spec, ok := Lookup("propose_project_rename")
	if !ok {
		t.Fatal("expected Lookup(propose_project_rename) to succeed")
	}
	if spec.CanonicalName != "verdor_propose_project_rename" {
		t.Fatalf("alias canonical name = %q, want verdor_propose_project_rename", spec.CanonicalName)
	}
	if spec.Domain != corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SESSION_META || spec.Action != "propose_rename" {
		t.Fatalf("unexpected alias spec: %+v", spec)
	}
}

func TestReadOnlyAndRegistrationValidation(t *testing.T) {
	if !IsReadOnlyBuiltin("verdor_browser_snapshot") {
		t.Error("verdor_browser_snapshot should be read-only")
	}
	if !IsReadOnlyBuiltin("verdor_computer_observe") {
		t.Error("verdor_computer_observe should be read-only")
	}
	if !IsReadOnlyBuiltin("verdor_read_shell_output") {
		t.Error("verdor_read_shell_output should be read-only")
	}
	if IsReadOnlyBuiltin("verdor_browser_click") {
		t.Error("verdor_browser_click must not be read-only")
	}
	if IsReadOnlyBuiltin("verdor_artifact_create") {
		t.Error("verdor_artifact_create must not be read-only")
	}
	if IsReadOnlyBuiltin("request_project_mount") {
		t.Error("request_project_mount must not be read-only")
	}
	if IsKnownBuiltin("nonexistent_custom_tool") {
		t.Error("unknown tool must not be recognized as built-in")
	}
	if err := ValidateBuiltinRegistration("unregistered_new_tool"); err == nil {
		t.Error("unregistered tool should fail ValidateBuiltinRegistration")
	}
}
