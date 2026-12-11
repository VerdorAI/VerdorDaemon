package external

import (
	"encoding/json"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestCodexProtocol_ModeAndSandboxMappingNoUntrustedLeak(t *testing.T) {
	// 严格验证 accept-edits 绝不误映射为 "untrusted"（design/0049 §三.3）。
	vMode, approval, sandboxMode, policy := mapVerdorModeToCodex("accept-edits", []string{"/repo"})
	if vMode != "accept-edits" || approval != "on-request" || sandboxMode != "workspace-write" {
		t.Fatalf("unexpected accept-edits mapping: mode=%q approval=%q sandbox=%q", vMode, approval, sandboxMode)
	}
	if policy == nil || policy.Type != "workspaceWrite" || len(policy.WritableRoots) != 1 || policy.WritableRoots[0] != "/repo" {
		t.Fatalf("unexpected sandboxPolicy: %+v", policy)
	}

	_, pApp, pSbx, pPol := mapVerdorModeToCodex("plan", nil)
	if pApp != "on-request" || pSbx != "read-only" || pPol == nil || pPol.Type != "readOnly" {
		t.Fatalf("unexpected plan mapping: %q %q %+v", pApp, pSbx, pPol)
	}

	_, yApp, ySbx, yPol := mapVerdorModeToCodex("yolo", nil)
	if yApp != "never" || ySbx != "danger-full-access" || yPol == nil || yPol.Type != "dangerFullAccess" {
		t.Fatalf("unexpected yolo mapping: %q %q %+v", yApp, ySbx, yPol)
	}
}

func TestCodexProtocol_EncodeTurnInputsWithImages(t *testing.T) {
	items, err := encodeCodexTurnInputs(contracts.TurnInput{
		Prompt:   "检查截图",
		Mentions: []string{"app.go"},
		Attachments: []contracts.TurnAttachment{
			{
				Name:     "inline.png",
				MimeType: "image/png",
				Kind:     corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE,
				Data:     []byte{1, 2, 3},
			},
			{
				Name:      "local.png",
				Kind:      corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE,
				LocalPath: "/tmp/local.png",
			},
		},
	})
	if err != nil {
		t.Fatalf("encodeCodexTurnInputs failed: %v", err)
	}
	if len(items) != 3 {
		t.Fatalf("expected 3 input items, got %d", len(items))
	}
	raw, _ := json.Marshal(items)
	if len(raw) == 0 {
		t.Fatal("empty marshaled items")
	}
}

func TestCodexProtocol_BuildUserInputAnswersSupportsIDAndQuestionKey(t *testing.T) {
	qs := []codexUserInputQuestion{
		{ID: "q_db", Question: "Which database?"},
		{ID: "q_env", Question: "Target env?"},
	}
	ans := buildCodexUserInputAnswers(qs, contracts.ApprovalDecision{
		Kind:             corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
		UpdatedInputJSON: `{"answers":{"Which database?":"PostgreSQL","q_env":"staging"}}`,
	})
	if len(ans["q_db"].Answers) != 1 || ans["q_db"].Answers[0] != "PostgreSQL" {
		t.Fatalf("expected q_db answered via question text key, got %+v", ans["q_db"])
	}
	if len(ans["q_env"].Answers) != 1 || ans["q_env"].Answers[0] != "staging" {
		t.Fatalf("expected q_env answered via ID key, got %+v", ans["q_env"])
	}
}
