package contracts

import (
	"errors"
	"regexp"
	"testing"
)

func TestCodedError_UnwrapAndHelpers(t *testing.T) {
	t.Parallel()

	cause := errors.New("underlying io error")
	err := WrapCodedError(
		ErrInvalidArgument,
		ReasonProjectPathContainsVerdorRoot,
		cause,
		"path contains verdor root",
		map[string]string{"target_name": "VerdorDesktop"},
	).WithViolations(
		NewFieldViolation("origin_root_path", ReasonProjectPathContainsVerdorRoot, map[string]string{"target_name": "VerdorDesktop"}),
	)

	if !errors.Is(err, ErrInvalidArgument) {
		t.Fatal("expected errors.Is to match Sentinel ErrInvalidArgument")
	}
	if !errors.Is(err, cause) {
		t.Fatal("expected errors.Is to match wrapped Cause")
	}

	var ce *CodedError
	if !errors.As(err, &ce) {
		t.Fatal("expected errors.As to match *CodedError")
	}
	if ce.Reason != ReasonProjectPathContainsVerdorRoot {
		t.Fatalf("Reason=%q, want %q", ce.Reason, ReasonProjectPathContainsVerdorRoot)
	}
	if len(ce.Violations) != 1 || ce.Violations[0].Field != "origin_root_path" {
		t.Fatalf("unexpected violations: %+v", ce.Violations)
	}
	if err.Error() != "path contains verdor root" {
		t.Fatalf("Error()=%q, want fallback text", err.Error())
	}

	noCause := NewCodedError(ErrNotFound, ReasonNotFound, "", nil)
	if !errors.Is(noCause, ErrNotFound) {
		t.Fatal("expected errors.Is to match ErrNotFound without Cause")
	}
	if noCause.Error() != ErrNotFound.Error() {
		t.Fatalf("Error()=%q, want %q", noCause.Error(), ErrNotFound.Error())
	}
}

func TestAllErrorReasons_FormatAndUniqueness(t *testing.T) {
	t.Parallel()

	pattern := regexp.MustCompile(`^[A-Z][A-Z0-9_]{2,63}$`)
	reasons := AllErrorReasons()
	if len(reasons) < 50 {
		t.Fatalf("expected at least 50 registered reasons, got %d", len(reasons))
	}
	seen := make(map[ErrorReason]struct{}, len(reasons))
	for _, r := range reasons {
		if !pattern.MatchString(string(r)) {
			t.Fatalf("invalid error reason format: %q", r)
		}
		if _, dup := seen[r]; dup {
			t.Fatalf("duplicate error reason: %q", r)
		}
		seen[r] = struct{}{}
	}
}

func TestLocaleNormalizers(t *testing.T) {
	t.Parallel()

	if got := NormalizeSettingsLocale(""); got != "" {
		t.Fatalf("NormalizeSettingsLocale(\"\")=%q, want empty", got)
	}
	if got := ResolveSettingsLocale(""); got != SettingsLocaleSystem {
		t.Fatalf("ResolveSettingsLocale(\"\")=%q, want system", got)
	}
	if got := NormalizeSettingsLocale("zh-cn"); got != SettingsLocaleZhCN {
		t.Fatalf("got %q, want zh-CN", got)
	}
	if got := NormalizeSettingsLocale("en_US"); got != SettingsLocaleEnUS {
		t.Fatalf("got %q, want en-US", got)
	}
	if got := NormalizeSettingsLocale("fr-FR"); got != SettingsLocaleSystem {
		t.Fatalf("unknown locale=%q, want system", got)
	}

	if got := NormalizeOutputLocale(""); got != "" {
		t.Fatalf("NormalizeOutputLocale(\"\")=%q, want empty", got)
	}
	if got := ResolveOutputLocale(""); got != OutputLocaleFollowUI {
		t.Fatalf("ResolveOutputLocale(\"\")=%q, want follow_ui", got)
	}
	if got := NormalizeOutputLocale("zh-CN"); got != SettingsLocaleZhCN {
		t.Fatalf("got %q, want zh-CN", got)
	}
	if got := NormalizeOutputLocale("unknown"); got != OutputLocaleFollowUI {
		t.Fatalf("got %q, want follow_ui", got)
	}
}
