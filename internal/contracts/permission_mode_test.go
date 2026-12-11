package contracts

import "testing"

func TestIsYOLOPermissionMode(t *testing.T) {
	yoloModes := []string{
		"yolo",
		"YOLO",
		"bypass",
		"bypassPermissions",
		"bypass-permissions",
		"bypass_permissions",
		"dangerously-skip-permissions",
		"dangerously_skip_permissions",
		"full",
	}
	for _, m := range yoloModes {
		if !IsYOLOPermissionMode(m) {
			t.Fatalf("expected %q to be recognized as YOLO permission mode", m)
		}
	}

	nonYOLO := []string{"", "default", "ask", "plan", "accept-edits", "dont-ask"}
	for _, m := range nonYOLO {
		if IsYOLOPermissionMode(m) {
			t.Fatalf("expected %q NOT to be recognized as YOLO permission mode", m)
		}
	}
}

func TestExtractPermissionModeFromHarnessOptions(t *testing.T) {
	if mode, ok := ExtractPermissionModeFromHarnessOptions(nil); ok || mode != "" {
		t.Fatalf("expected empty/false for nil map, got (%q, %v)", mode, ok)
	}
	if mode, ok := ExtractPermissionModeFromHarnessOptions(map[string]string{"model": "gpt-5"}); ok || mode != "" {
		t.Fatalf("expected empty/false when no mode keys present, got (%q, %v)", mode, ok)
	}
	if mode, ok := ExtractPermissionModeFromHarnessOptions(map[string]string{"mode": "yolo", "permission_mode": "default"}); !ok || mode != "yolo" {
		t.Fatalf("expected mode priority over permission_mode, got (%q, %v)", mode, ok)
	}
	if mode, ok := ExtractPermissionModeFromHarnessOptions(map[string]string{"PERMISSION_MODE": "accept-edits"}); !ok || mode != "accept-edits" {
		t.Fatalf("expected case-insensitive permission_mode lookup, got (%q, %v)", mode, ok)
	}
	if mode, ok := ExtractPermissionModeFromHarnessOptions(map[string]string{"dangerously_skip_permissions": "true"}); !ok || mode != DefaultYOLOModeValue {
		t.Fatalf("expected dangerously_skip_permissions=true -> yolo, got (%q, %v)", mode, ok)
	}
	if mode, ok := ExtractPermissionModeFromHarnessOptions(map[string]string{"dangerously-skip-permissions": "false"}); !ok || mode != DefaultPermissionModeDefaultValue {
		t.Fatalf("expected dangerously-skip-permissions=false -> default, got (%q, %v)", mode, ok)
	}
}
