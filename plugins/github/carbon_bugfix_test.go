package github

import (
	"strings"
	"testing"
)

func TestFormatActionJobsAndChecksCancelledNotFailed(t *testing.T) {
	cancelledJobs := []ghActionJob{
		{ID: 1, Status: "completed", Conclusion: "success"},
		{ID: 2, Status: "completed", Conclusion: "cancelled"},
	}
	zhJobs := formatActionJobsSummary("zh-CN", cancelledJobs)
	if strings.Contains(zhJobs, "失败") || !strings.Contains(zhJobs, "已取消") {
		t.Fatalf("expected cancelled jobs summary without 失败, got %q", zhJobs)
	}
	enJobs := formatActionJobsSummary("en-US", cancelledJobs)
	if strings.Contains(strings.ToLower(enJobs), "failed") || !strings.Contains(strings.ToLower(enJobs), "cancelled") {
		t.Fatalf("expected cancelled jobs summary without failed, got %q", enJobs)
	}

	cancelledChecks := []ghCheckRun{
		{ID: 1, Status: "completed", Conclusion: "cancelled"},
	}
	zhChecks := formatPRChecksFooter("zh-CN", cancelledChecks)
	if strings.Contains(zhChecks, "失败") || !strings.Contains(zhChecks, "已取消") {
		t.Fatalf("expected cancelled checks footer without 失败, got %q", zhChecks)
	}

	mixedChecks := []ghCheckRun{
		{ID: 1, Status: "completed", Conclusion: "success"},
		{ID: 2, Status: "completed", Conclusion: "cancelled"},
	}
	enChecks := formatPRChecksFooter("en-US", mixedChecks)
	if strings.Contains(strings.ToLower(enChecks), "failed") || !strings.Contains(strings.ToLower(enChecks), "cancelled") {
		t.Fatalf("expected mixed cancelled checks footer without failed, got %q", enChecks)
	}
}

func TestAttachReviewInlineCommentsKeepsStandaloneComments(t *testing.T) {
	items := []rawTimelineItem{
		{
			OrigIndex: 0,
			Entry: sliceTimelineEntry{
				ID:        "100",
				EntryKind: "comment",
				Author:    "alice",
				Body:      "first comment",
			},
		},
	}
	reviewComments := []ghReviewComment{
		{
			ID:                  7001,
			PullRequestReviewID: 0,
			Path:                "src/app.ts",
			Line:                42,
			Side:                "RIGHT",
			Body:                "standalone inline note",
			HTMLURL:             "https://github.com/org/repo/pull/9#discussion_r7001",
			CreatedAt:           "2026-12-30T08:00:00Z",
			User:                ghUser{Login: "bob"},
		},
	}

	out := attachReviewInlineComments(items, reviewComments)
	if len(out) != 2 {
		t.Fatalf("expected standalone inline review comment to be synthesized into timeline, got %d items", len(out))
	}
	found := false
	for _, it := range out {
		if it.Entry.EntryKind == "review" && len(it.Entry.InlineComments) == 1 && it.Entry.InlineComments[0].ID == "7001" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected synthesized review entry containing inline comment 7001, got %+v", out)
	}
}
