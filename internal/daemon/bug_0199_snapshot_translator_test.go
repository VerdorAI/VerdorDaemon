package daemon

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

type preloadedStubProjectManager struct {
	contracts.ProjectManager
	projectionDir   string
	realRoot        string
	factoryCalls    atomic.Int32
	resolverCalls   atomic.Int32
	directTranslate atomic.Int32
}

func (m *preloadedStubProjectManager) NewVirtualPathResolver(
	_ context.Context,
	_ string,
) (func(inputPath string, atUnixMs int64) (contracts.PathTranslationResult, error), error) {
	m.factoryCalls.Add(1)
	prefix := m.projectionDir + "/repo/"
	return func(inputPath string, _ int64) (contracts.PathTranslationResult, error) {
		m.resolverCalls.Add(1)
		if strings.HasPrefix(inputPath, prefix) {
			return contracts.PathTranslationResult{
				InputPath:      inputPath,
				TranslatedPath: m.realRoot + "/" + strings.TrimPrefix(inputPath, prefix),
				Matched:        true,
			}, nil
		}
		return contracts.PathTranslationResult{InputPath: inputPath, TranslatedPath: inputPath}, nil
	}, nil
}

func (m *preloadedStubProjectManager) TranslateVirtualToReal(_ context.Context, _, inputPath string, _ int64) (contracts.PathTranslationResult, error) {
	m.directTranslate.Add(1)
	return contracts.PathTranslationResult{InputPath: inputPath, TranslatedPath: inputPath}, nil
}

func TestBug0199_SnapshotTranslatorCoversPlanUpdatedAndPlansWithZeroNPlusOne(t *testing.T) {
	projDir := "/Users/dev/.verdor/daemon/p/0123456789abcdef"
	realDir := "/Users/dev/work/real-repo"
	pm := &preloadedStubProjectManager{
		projectionDir: projDir,
		realRoot:      realDir,
	}

	tr := newSnapshotPathTranslator(context.Background(), pm, "proj-1", projDir)
	if tr == nil {
		t.Fatal("expected non-nil snapshotPathTranslator")
	}

	virtFile := projDir + "/repo/cmd/main.go"
	wantFile := realDir + "/cmd/main.go"

	// 1. 验证 PlanUpdated 事件帧的所有字段均被翻译，绝不泄露 p/<hash>/。
	planFrame := &corev1.SessionServerFrame{
		SessionId:       "sess-1",
		Seq:             10,
		TimestampUnixMs: 2000,
		Event: &corev1.SessionServerFrame_PlanUpdated{
			PlanUpdated: &corev1.PlanUpdatedEvent{
				Plan: &corev1.SessionPlanSnapshot{
					PlanId:          "plan-1",
					Title:           "编辑 " + virtFile,
					Explanation:     "检查 " + virtFile,
					FilePath:        virtFile,
					MarkdownContent: "参见 " + virtFile,
					UpdatedUnixMs:   2000,
					Entries: []*corev1.SessionPlanEntry{
						{
							Content:     "修改 " + virtFile,
							ActiveLabel: "处理 " + virtFile,
							Description: "详情 " + virtFile,
						},
					},
				},
			},
		},
	}

	gotFrame := tr.translateSessionFrame(planFrame)
	gotPlan := gotFrame.GetPlanUpdated().GetPlan()
	if gotPlan == nil {
		t.Fatal("expected PlanUpdated payload")
	}
	for name, val := range map[string]string{
		"Title":           gotPlan.GetTitle(),
		"Explanation":     gotPlan.GetExplanation(),
		"FilePath":        gotPlan.GetFilePath(),
		"MarkdownContent": gotPlan.GetMarkdownContent(),
		"Entry.Content":   gotPlan.GetEntries()[0].GetContent(),
		"Entry.Label":     gotPlan.GetEntries()[0].GetActiveLabel(),
		"Entry.Desc":      gotPlan.GetEntries()[0].GetDescription(),
	} {
		if strings.Contains(val, "/p/0123456789abcdef/") {
			t.Fatalf("PlanUpdated.%s leaked virtual projection path: %q", name, val)
		}
		if !strings.Contains(val, wantFile) {
			t.Fatalf("PlanUpdated.%s = %q, want translated path %q", name, val, wantFile)
		}
	}

	// 2. 验证 snap.Plans 批量翻译复用同一预加载翻译器且不修改原切片。
	origPlans := []*corev1.SessionPlanSnapshot{
		{
			PlanId:        "plan-snap",
			Title:         "方案 " + virtFile,
			FilePath:      virtFile,
			UpdatedUnixMs: 2000,
		},
	}
	translatedPlans := tr.translateSessionPlans(origPlans)
	if len(translatedPlans) != 1 || translatedPlans[0].GetFilePath() != wantFile {
		t.Fatalf("unexpected translatedPlans: %+v", translatedPlans)
	}
	if origPlans[0].GetFilePath() != virtFile {
		t.Fatalf("expected original plan snapshot not mutated")
	}

	// 3. 验证相同 (inputPath, atUnixMs) 命中缓存，仅初始化预加载 1 次且零直接单次查库。
	if pm.factoryCalls.Load() != 1 {
		t.Fatalf("expected NewVirtualPathResolver called once, got %d", pm.factoryCalls.Load())
	}
	if pm.resolverCalls.Load() != 1 {
		t.Fatalf("expected repeated token lookups cached to 1 resolver call, got %d", pm.resolverCalls.Load())
	}
	if pm.directTranslate.Load() != 0 {
		t.Fatalf("expected 0 direct TranslateVirtualToReal calls, got %d", pm.directTranslate.Load())
	}

	// 4. 验证 translateStoredMessagesForClient 同步走预加载翻译路径。
	msgs := translateStoredMessagesForClient(context.Background(), pm, "proj-1", projDir, []*contracts.StoredMessage{
		{
			MessageID:     "m1",
			SessionID:     "sess-1",
			Role:          corev1.MessageRole_MESSAGE_ROLE_ASSISTANT,
			CreatedUnixMs: 2000,
			Blocks: []*corev1.ContentBlock{
				{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: "done " + virtFile}}},
			},
		},
	})
	if len(msgs) != 1 || !strings.Contains(msgs[0].GetBlocks()[0].GetText().GetText(), wantFile) {
		t.Fatalf("expected ListSessionMessages translation to resolve virtual path, got %+v", msgs)
	}
	if pm.directTranslate.Load() != 0 {
		t.Fatalf("expected translateStoredMessagesForClient to use preloaded resolver, got %d direct calls", pm.directTranslate.Load())
	}
}
