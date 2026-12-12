package daemon

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	bambooharness "github.com/VerdorAI/VerdorDaemon/internal/harness/bamboo"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"github.com/bamboo-services/bamboo-messages/bamboo"
	"google.golang.org/protobuf/proto"
)

func TestBambooRequestedModelHistory(t *testing.T) {
	ctx := context.Background()
	mgr, err := config.NewManager(config.WithHomeDir(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	configure := func(id string, models ...string) {
		t.Helper()
		p := contracts.ModelProviderConfig{DisplayName: id, BaseURL: "https://example.invalid/v1", API: config.APIOpenAICompletions, AuthOptional: id != "locked"}
		for _, name := range models {
			p.Models = append(p.Models, contracts.ModelEntryConfig{ID: name, Name: name})
		}
		if _, err := mgr.UpsertModelProvider(ctx, id, p); err != nil {
			t.Fatal(err)
		}
	}
	configure("a", "shared", "default")
	configure("b", "shared", "b/org/model")
	configure("locked", "private")
	provider, model := "a", "default"
	if _, err := mgr.UpdateSettings(ctx, contracts.SettingsPatch{DefaultProvider: &provider, DefaultModel: &model}); err != nil {
		t.Fatal(err)
	}
	store, err := storage.Open(filepath.Join(t.TempDir(), "history.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	calls := make(chan *corev1.RequestedModel, 4)
	drv := bambooharness.NewDriver(mgr).WithClientBuilder(func(target platformai.ResolvedModelTarget) (bamboo.BambooClient, error) {
		calls <- &corev1.RequestedModel{ModelProvider: target.ProviderID, ModelId: target.ModelID}
		return nil, errors.New("offline failure after commit")
	})
	pool := NewDaemonCorePool(CorePoolConfig{Store: store, Config: mgr, Harnesses: harness.NewRegistry(harness.DriverDeps{Config: mgr}, drv)})
	defer pool.Close(ctx)
	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{WorkspaceRoot: t.TempDir(), HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO})
	if err != nil {
		t.Fatal(err)
	}
	sess := created.GetSession()
	if sess.GetModelProvider() != provider || sess.GetModelId() != model {
		t.Fatalf("wrong default: %v", sess)
	}
	id := sess.GetSessionId()
	submit := func(cmd, p, m string) error {
		_, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{SessionId: id, ClientCmdId: cmd, Command: &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "hello", ModelProvider: p, ModelId: m}}})
		return err
	}
	switchTo := func(value string) error {
		_, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{SessionId: id, ClientCmdId: "switch-" + value, Command: &corev1.SendSessionCommandRequest_SetConfigOption{SetConfigOption: &corev1.SetSessionConfigOptionCommand{OptionId: "model", Value: value}}})
		return err
	}
	snapshot := func() *corev1.GetSessionSnapshotResponse {
		t.Helper()
		snap, err := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: id, RecentMessageLimit: 20, RecentEventLimit: 20})
		if err != nil {
			t.Fatal(err)
		}
		return snap
	}
	for _, tc := range []struct{ cmd, p, m string }{
		{"ambiguous", "", "shared"}, {"provider-only", "a", ""}, {"missing-auth", "locked", "private"}, {"deleted", "b", "missing"}, {"mixed", "a", "b::shared"},
	} {
		if err := submit(tc.cmd, tc.p, tc.m); err == nil {
			t.Fatalf("accepted %s", tc.cmd)
		}
	}
	if err := switchTo("locked::private"); err == nil {
		t.Fatal("accepted inaccessible model")
	}
	before := snapshot()
	if len(before.GetMessages()) != 0 || before.GetSession().GetModelId() != model || len(calls) != 0 {
		t.Fatal("invalid selection changed binding or committed a turn")
	}
	for _, frame := range before.GetRecentEvents() {
		if frame.GetUserTurnCommitted() != nil {
			t.Fatal("invalid turn committed")
		}
	}

	// 旧请求仅传唯一模型时，不能拼入会话绑定的服务商。提交后启动失败仍保留请求模型。
	_ = submit("override", "", "b/org/model")
	want := &corev1.RequestedModel{ModelProvider: "b", ModelId: "b/org/model"}
	select {
	case got := <-calls:
		if !proto.Equal(got, want) {
			t.Fatalf("builder got %v", got)
		}
	default:
		t.Fatal("client builder not called")
	}
	if snapshot().GetSession().GetModelId() != model {
		t.Fatal("override changed binding")
	}
	if err := switchTo("b::shared"); err != nil {
		t.Fatal(err)
	}
	configure("b", "other")
	pool.RefreshBambooSessionsConfigOptions(ctx)
	if err := submit("stale", "", ""); err == nil {
		t.Fatal("deleted binding fell back to another model")
	}
	snap := snapshot()
	if snap.GetSession().GetModelId() != "shared" || len(calls) != 0 {
		t.Fatal("deleted binding silently changed")
	}
	page, err := pool.ListSessionMessages(ctx, &corev1.ListSessionMessagesRequest{SessionId: id, Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, msgs := range [][]*corev1.StoredMessage{snap.GetMessages(), page.GetMessages()} {
		if len(msgs) != 1 || !proto.Equal(msgs[0].GetRequestedModel(), want) {
			t.Fatalf("wrong history: %v", msgs)
		}
	}
	events, err := store.ListEventsAfter(ctx, id, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	commits := 0
	for _, ev := range events {
		if user := ev.Frame.GetUserTurnCommitted(); user != nil {
			commits++
			if ev.Frame.GetTurnId() != snap.GetMessages()[0].GetTurnId() || !proto.Equal(user.GetRequestedModel(), want) {
				t.Fatalf("wrong event: %v", ev.Frame)
			}
		}
	}
	if commits != 1 {
		t.Fatalf("got %d commits", commits)
	}
}
