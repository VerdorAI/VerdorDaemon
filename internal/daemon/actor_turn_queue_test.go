package daemon

import (
	"context"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	bambooharness "github.com/VerdorAI/VerdorDaemon/internal/harness/bamboo"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/bamboo-services/bamboo-messages/bamboo"
)

// TestBambooQueueUsesCommittedTurns 阻塞第一次 Chat，避免以睡眠猜测队列是否已投递。
func TestBambooQueueUsesCommittedTurns(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	mgr, err := config.NewManager(config.WithHomeDir(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	_, err = mgr.UpsertModelProvider(ctx, "local", contracts.ModelProviderConfig{BaseURL: "http://127.0.0.1:1/v1", API: config.APIOpenAICompletions, AuthOptional: true, Models: []contracts.ModelEntryConfig{{ID: "a"}, {ID: "b"}}})
	if err != nil {
		t.Fatal(err)
	}
	models := make(chan string)
	started := make(chan struct{}, 8)
	drv := bambooharness.NewDriver(mgr).WithClientBuilder(func(platformai.ResolvedModelTarget) (bamboo.BambooClient, error) {
		started <- struct{}{}
		return &stubBambooClient{requestedModels: models}, nil
	})
	pool := NewDaemonCorePool(CorePoolConfig{Store: newMemStore(), Config: mgr, Harnesses: harness.NewRegistry(harness.DriverDeps{Config: mgr}, drv)})
	defer pool.Close(context.Background())
	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{WorkspaceRoot: t.TempDir(), HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO, ModelProvider: "local", ModelId: "a"})
	if err != nil {
		t.Fatal(err)
	}
	id := created.GetSession().GetSessionId()
	send := func(cmd string, req *corev1.SendSessionCommandRequest) *corev1.SendSessionCommandResponse {
		t.Helper()
		req.SessionId = id
		req.ClientCmdId = cmd
		ack, err := pool.SendSessionCommand(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		return ack
	}
	follow := func(cmd string) {
		send(cmd, &corev1.SendSessionCommandRequest{Command: &corev1.SendSessionCommandRequest_FollowUp{FollowUp: &corev1.FollowUpCommand{Text: "repeat"}}})
	}
	snapshot := func() []*corev1.UserTurnCommittedEvent {
		t.Helper()
		snap, err := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: id, RecentEventLimit: 100})
		if err != nil {
			t.Fatal(err)
		}
		var users []*corev1.UserTurnCommittedEvent
		for _, frame := range snap.RecentEvents {
			if frame.GetSteerCommitted() != nil || frame.GetFollowUpCommitted() != nil {
				t.Fatal("queue leaked into active turn")
			}
			if user := frame.GetUserTurnCommitted(); user != nil {
				users = append(users, user)
			}
		}
		return users
	}
	send("first", &corev1.SendSessionCommandRequest{Command: &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "start"}}})
	follow("withdraw")
	cleared := send("clear", &corev1.SendSessionCommandRequest{Command: &corev1.SendSessionCommandRequest_ClearQueue{ClearQueue: &corev1.ClearQueueCommand{}}})
	if len(cleared.ClearedFollowUp) != 1 || cleared.ClearedFollowUp[0] != "repeat" {
		t.Fatal("queue was not recoverable")
	}
	follow("one")
	follow("one")
	follow("two")
	send("priority", &corev1.SendSessionCommandRequest{Command: &corev1.SendSessionCommandRequest_Steer{Steer: &corev1.SteerCommand{Text: "priority"}}})
	send("switch", &corev1.SendSessionCommandRequest{Command: &corev1.SendSessionCommandRequest_SetConfigOption{SetConfigOption: &corev1.SetSessionConfigOptionCommand{OptionId: "model", Value: "local::b"}}})
	for i, cmd := range []string{"first", "priority", "one", "two"} {
		select {
		case <-started:
			// SDK 尚阻塞在 models 发送上；先观察本轮快照，再放行下一轮。
			users := snapshot()
			var model string
			select {
			case model = <-models:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			want := "b"
			if i == 0 {
				want = "a"
			}
			if len(users) != i+1 || users[i].ClientCmdId != cmd || users[i].GetRequestedModel().GetModelId() != want || model != want {
				t.Fatalf("step %d: model %s, events %+v", i, model, users)
			}
		case <-ctx.Done():
			t.Fatalf("waiting for command %s: %v", cmd, ctx.Err())
		}
	}
}
