package nativetool

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/proto"
)

func TestBuildPreProjectionSecurityAndC5(t *testing.T) {
	// Browser fill 严禁把输入值落入 target_label
	fillU := Unwrap("verdor_browser_fill", `{"tab_id":"tab-1","selector":"#pwd","value":"super-secret-password"}`)
	fillMeta := BuildPreProjection(fillU, corev1.NativeToolPhase_NATIVE_TOOL_PHASE_RUNNING, "nt_1")
	if fillMeta == nil || fillMeta.GetBrowser() == nil {
		t.Fatal("expected browser detail for fill")
	}
	if fillMeta.GetBrowser().GetTargetLabel() != "" {
		t.Fatalf("fill target_label must be empty to prevent secret leak, got %q", fillMeta.GetBrowser().GetTargetLabel())
	}

	// Computer Use 严守 C5：禁止透出 window_title/text/coordinates，始终 redacted=true
	compU := Unwrap("call_mcp_tool", `{"ServerName":"verdor-core","ToolName":"verdor_computer_act","Arguments":{"action":"type","window_title":"1Password Vault","text":"my-pass","x":120,"y":240}}`)
	compMeta := BuildPreProjection(compU, corev1.NativeToolPhase_NATIVE_TOOL_PHASE_RUNNING, "nt_2")
	if compMeta == nil || compMeta.GetComputer() == nil {
		t.Fatal("expected computer detail")
	}
	c := compMeta.GetComputer()
	if !c.GetRedacted() || c.GetActCategory() != "type" || c.GetAppDisplayName() != "" {
		t.Fatalf("unexpected computer detail: %+v", c)
	}
	if !IsStrictDisallowAlwaysDomain(compMeta) {
		t.Fatal("computer domain must disallow ALLOW_ALWAYS")
	}
}

func TestHydratePendingApprovalMetaAndStrictDomains(t *testing.T) {
	pa := &corev1.PendingApproval{
		ApprovalId: "apr-1",
		ToolName:   "call_mcp_tool",
		InputJson:  `{"ServerName":"verdor-core","ToolName":"request_project_mount","Arguments":{"action":"attach","display_name":"VerdorDaemon"}}`,
	}
	HydratePendingApprovalMeta(pa)
	if pa.ToolMeta == nil {
		t.Fatal("expected ToolMeta to be hydrated")
	}
	if pa.ToolMeta.GetNativeDomain() != corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_WORKSPACE_MOUNT {
		t.Fatalf("domain = %v, want WORKSPACE_MOUNT", pa.ToolMeta.GetNativeDomain())
	}
	if pa.ToolMeta.GetPhase() != corev1.NativeToolPhase_NATIVE_TOOL_PHASE_WAITING_APPROVAL {
		t.Fatalf("phase = %v, want WAITING_APPROVAL", pa.ToolMeta.GetPhase())
	}
	if !IsStrictDisallowAlwaysDomain(pa.ToolMeta) {
		t.Fatal("workspace mount approval must be strict disallow always")
	}

	// request_session_archive 严禁 ALLOW_ALWAYS，但 manage_session_tags 允许
	archMeta := BuildPreProjection(Unwrap("request_session_archive", `{}`), corev1.NativeToolPhase_NATIVE_TOOL_PHASE_WAITING_APPROVAL, "")
	if !IsStrictDisallowAlwaysDomain(archMeta) {
		t.Fatal("request_session_archive must disallow ALLOW_ALWAYS")
	}
	tagMeta := BuildPreProjection(Unwrap("verdor_manage_session_tags", `{"action":"add"}`), corev1.NativeToolPhase_NATIVE_TOOL_PHASE_RUNNING, "")
	if IsStrictDisallowAlwaysDomain(tagMeta) {
		t.Fatal("verdor_manage_session_tags should not be in strict disallow always set")
	}
}

func TestSanitizeVirtualPathAndByteBudget(t *testing.T) {
	raw := "failed to read /Users/alice/.verdor/daemon/p/43e986482b1e8967/VerdorDaemon/secret.txt"
	cleaned := SanitizeVirtualPath(raw)
	if strings.Contains(cleaned, "43e986482b1e8967") || strings.Contains(cleaned, ".verdor/daemon/p") {
		t.Fatalf("virtual path leaked: %q", cleaned)
	}

	host, sum := SanitizeURLSummary("https://user:pass@example.com/path?q=1#frag")
	if host != "example.com" || strings.Contains(sum, "user:pass") || strings.Contains(sum, "#frag") {
		t.Fatalf("URL credentials or fragment leaked: host=%q sum=%q", host, sum)
	}

	huge := &corev1.ToolInvocationMeta{
		Origin:        corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
		CanonicalName: "verdor_browser_open",
		Detail: &corev1.ToolInvocationMeta_Browser{
			Browser: &corev1.BrowserToolDetail{
				Action:        corev1.BrowserToolAction_BROWSER_TOOL_ACTION_OPEN,
				ReleaseReason: strings.Repeat("超长内容", 8000),
				UrlSummary:    "https://example.com/" + strings.Repeat("a", 20000),
			},
		},
	}
	bounded := SanitizeAndBoundMeta(huge)
	if sz := proto.Size(bounded); sz > MaxMetaProtoBytes {
		t.Fatalf("bounded proto size %d exceeds %d", sz, MaxMetaProtoBytes)
	}
}

func TestNativeToolEventLogValueHidesRawArgs(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	ev := contracts.NativeToolEvent{
		Kind:          contracts.NativeToolEventStarted,
		SessionID:     "sess-1",
		ExecutionID:   "nt_abc",
		CanonicalName: "verdor_computer_act",
		RawArgsJSON:   `{"text":"SUPER_SECRET_KEYSTROKE_999"}`,
	}
	logger.Info("native tool dispatch", "event", ev)
	if strings.Contains(buf.String(), "SUPER_SECRET_KEYSTROKE_999") {
		t.Fatalf("slog output leaked RawArgsJSON: %s", buf.String())
	}
}
