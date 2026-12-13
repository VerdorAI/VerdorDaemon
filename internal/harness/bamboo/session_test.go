package bamboo

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"testing/synctest"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/bamboo-services/bamboo-messages/bamboo"
)

// gatedClient 在实际模型入口记录消息，由测试控制每轮何时返回。
type gatedClient struct {
	stubStreamClient
	requests chan []bamboo.BambooMessage
	release  chan struct{}
}

func (c *gatedClient) Chat(ctx context.Context, messages []bamboo.BambooMessage, system string, cfg *bamboo.RequestConfig) (<-chan bamboo.StreamEvent, error) {
	select {
	case c.requests <- messages:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case <-c.release:
		return c.stubStreamClient.Chat(ctx, messages, system, cfg)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func newSessionTestManager(t *testing.T) *config.Manager {
	t.Helper()
	ctx := context.Background()
	mgr := newTestManager(t)
	if err := mgr.SetProviderAuth(ctx, "openai", contracts.ModelProviderAuthConfig{Type: "api_key", Key: "sk-test-bamboo-12345678"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.UpsertModelProvider(ctx, "openai", contracts.ModelProviderConfig{
		DisplayName: "OpenAI", BaseURL: "https://api.openai.com/v1", API: config.APIOpenAICompletions,
		Models: []contracts.ModelEntryConfig{{ID: "gpt-4.1", Name: "GPT-4.1"}},
	}); err != nil {
		t.Fatal(err)
	}
	return mgr
}

// boundaryTool 在插件执行期间阻塞，验证设置边界标记不会取消在途调用。
type boundaryTool struct {
	contracts.PluginToolRuntime
	started chan context.Context
	release chan struct{}
}

func (p *boundaryTool) ExecuteAITool(ctx context.Context, _, _, _, _ string) (string, error) {
	p.started <- ctx
	select {
	case <-p.release:
		return "done", nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func TestBambooSessionBoundarySteer(t *testing.T) {
	mgr := newSessionTestManager(t)
	for _, mode := range []string{"pending", "withdrawn", "stale", "idle"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()
				tool := &boundaryTool{started: make(chan context.Context), release: make(chan struct{})}
				client := &gatedClient{requests: make(chan []bamboo.BambooMessage), release: make(chan struct{})}
				s := newBambooSession(mgr, func(platformai.ResolvedModelTarget) (bamboo.BambooClient, error) {
					return client, nil
				}, contracts.OpenSessionOptions{
					PluginRuntime: tool, PluginTools: []contracts.PluginToolSpec{{ToolName: "wait"}},
				}, "openai", "gpt-4.1", "", "yolo")
				start := func(text string) {
					t.Helper()
					if _, err := s.StartTurn(ctx, contracts.TurnInput{TurnID: "T", Prompt: text}); err != nil {
						t.Fatal(err)
					}
				}
				completed := func() {
					t.Helper()
					for ev := range s.Events() {
						if ev.Kind == contracts.CanonicalEventTurnSettled {
							if ev.TurnID != "T" || ev.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED || ev.ErrorMessage != "" {
								t.Fatalf("unexpected settlement: %+v", ev)
							}
							return
						}
					}
					t.Fatal("missing settlement")
				}
				s.SetBoundarySteer("T", true) // 空闲时的请求不能带入新轮。
				start("A")
				<-client.requests
				for _, id := range []string{"one", "two"} {
					client.events = append(client.events,
						bamboo.StreamEvent{Type: bamboo.EventContentBlockStart, ContentBlock: bamboo.NewToolUseBlock(id, "wait", nil)},
						bamboo.StreamEvent{Type: bamboo.EventContentBlockDelta, Delta: &bamboo.StreamDelta{Type: bamboo.DeltaInputJSON, PartialJSON: "{}"}},
						bamboo.StreamEvent{Type: bamboo.EventContentBlockStop})
				}
				client.events = append(client.events, bamboo.StreamEvent{Type: bamboo.EventMessageDelta, Delta: &bamboo.MessageDelta{StopReason: bamboo.FinishReasonToolUse}}, bamboo.StreamEvent{Type: bamboo.EventMessageStop})
				client.release <- struct{}{}
				first := <-tool.started
				switch mode {
				case "pending", "withdrawn":
					s.SetBoundarySteer("T", true)
					if mode == "withdrawn" {
						s.SetBoundarySteer("T", false)
					}
				case "stale":
					s.SetBoundarySteer("old", true)
				}
				synctest.Wait()
				if first.Err() != nil {
					t.Fatal("first tool cancelled")
				}
				tool.release <- struct{}{}
				if second := <-tool.started; second.Err() != nil {
					t.Fatal("second tool cancelled")
				}
				tool.release <- struct{}{}
				want := []bamboo.BambooMessage{
					bamboo.NewUserMessage("A"),
					{Role: bamboo.RoleAssistant, Content: []bamboo.ContentBlock{bamboo.NewToolUseBlockWithRawInput("one", "wait", "{}"), bamboo.NewToolUseBlockWithRawInput("two", "wait", "{}")}},
					{Role: bamboo.RoleUser, Content: []bamboo.ContentBlock{bamboo.NewToolResultBlock("one", "done", false), bamboo.NewToolResultBlock("two", "done", false)}},
				}
				if mode == "pending" {
					// 必须先结算再由宿主续发，不能偷跑下一次模型请求。
					completed()
					stored, err := s.sessionStore.Load(ctx, s.storeKey)
					if err != nil || !reflect.DeepEqual(stored, want) {
						t.Fatalf("unexpected saved history: %#v, %v", stored, err)
					}
					start("B")
					want = append(want, bamboo.NewUserMessage("B"))
				}
				if got := <-client.requests; !reflect.DeepEqual(got, want) {
					t.Fatalf("unexpected model history: %#v", got)
				}
				client.events = []bamboo.StreamEvent{{Type: bamboo.EventMessageStop}}
				client.release <- struct{}{}
				completed()
				_ = s.Close(ctx)
			})
		})
	}
}

func TestBambooSessionHostFollowUpAfterRelease(t *testing.T) {
	ctx := context.Background()
	mgr := newSessionTestManager(t)
	synctest.Test(t, func(t *testing.T) {
		client := &gatedClient{
			requests: make(chan []bamboo.BambooMessage), release: make(chan struct{}),
			stubStreamClient: stubStreamClient{events: []bamboo.StreamEvent{
				{Type: bamboo.EventContentBlockDelta, Delta: &bamboo.StreamDelta{Type: bamboo.DeltaTextDelta, Text: "ok"}},
				{Type: bamboo.EventMessageStop},
			}},
		}
		s := newBambooSession(mgr, func(platformai.ResolvedModelTarget) (bamboo.BambooClient, error) {
			return client, nil
		}, contracts.OpenSessionOptions{}, "openai", "gpt-4.1", "", "")
		// 无缓冲通道让发送方停在结算事件上，排除接收后才清理的假阳性。
		s.events = make(chan contracts.CanonicalEvent)
		if caps := s.Capabilities(); caps.SupportsSteer || caps.SupportsFollowUp {
			t.Fatalf("unexpected native delivery capabilities: %v", caps)
		}
		for _, input := range []contracts.TurnInput{{TurnID: "T", Prompt: "A"}, {TurnID: "T2", Prompt: "C"}} {
			if _, err := s.StartTurn(ctx, input); err != nil {
				t.Fatal(err)
			}
			messages := <-client.requests
			var users []bamboo.BambooMessage
			for _, msg := range messages {
				if msg.Role == bamboo.RoleUser {
					users = append(users, msg)
				}
			}
			want := []bamboo.BambooMessage{bamboo.NewUserMessage("A")}
			if input.TurnID == "T" {
				if err := s.FollowUp(ctx, "C"); !errors.Is(err, contracts.ErrUnsupported) {
					t.Errorf("FollowUp: %v", err)
				}
				if err := s.Steer(ctx, "B"); !errors.Is(err, contracts.ErrUnsupported) {
					t.Errorf("Steer: %v", err)
				}
			} else {
				want = append(want, bamboo.NewUserMessage("C"))
			}
			if !reflect.DeepEqual(users, want) {
				t.Errorf("%s user messages: got %#v, want %#v", input.TurnID, users, want)
			}
			client.release <- struct{}{}
			if ev := <-s.Events(); ev.Kind != contracts.CanonicalEventTextDelta || ev.TextDelta != "ok" {
				t.Fatalf("unexpected text event: %+v", ev)
			}
			synctest.Wait()
			if s.activeTurnID != "" || s.activeCancel != nil {
				t.Error("turn still active at settlement")
			}
			if ev := <-s.Events(); ev.Kind != contracts.CanonicalEventTurnSettled || ev.TurnID != input.TurnID || ev.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
				t.Fatalf("unexpected settlement: %+v", ev)
			}
		}
		_ = s.Close(ctx)
	})
}
