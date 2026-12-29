package daemon

import (
	"context"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"google.golang.org/grpc/metadata"
)

type stubCallbackStream struct {
	ctx    context.Context
	mu     sync.Mutex
	frames []*corev1.CallbackFrame
	ch     chan *corev1.CallbackFrame
}

func newStubCallbackStream(ctx context.Context) *stubCallbackStream {
	return &stubCallbackStream{
		ctx: ctx,
		ch:  make(chan *corev1.CallbackFrame, 256),
	}
}

func (s *stubCallbackStream) Send(frame *corev1.CallbackFrame) error {
	s.mu.Lock()
	s.frames = append(s.frames, frame)
	s.mu.Unlock()
	select {
	case s.ch <- frame:
	default:
	}
	return nil
}

func (s *stubCallbackStream) SetHeader(metadata.MD) error  { return nil }
func (s *stubCallbackStream) SendHeader(metadata.MD) error { return nil }
func (s *stubCallbackStream) SetTrailer(metadata.MD)       {}
func (s *stubCallbackStream) Context() context.Context     { return s.ctx }
func (s *stubCallbackStream) SendMsg(any) error            { return nil }
func (s *stubCallbackStream) RecvMsg(any) error            { return nil }

func waitCallbackFrame(t *testing.T, s *stubCallbackStream) *corev1.CallbackFrame {
	t.Helper()
	select {
	case f := <-s.ch:
		return f
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for callback frame")
		return nil
	}
}

func TestCallbackBusPluginToolProgressFilteringAndShortCircuit(t *testing.T) {
	bus := NewCallbackBus("epoch-test", time.Hour)
	defer bus.Close()

	// 无订阅者与空 sessionID 必须零分配短路。
	if bus.HasPluginToolProgressSubscribers("", "verdor-github") {
		t.Fatal("expected false for empty sessionID")
	}
	if bus.HasPluginToolProgressSubscribers("sess-1", "verdor-github") {
		t.Fatal("expected false when no subscribers exist")
	}
	if n := bus.PublishPluginToolProgress("sess-1", "turn-1", 1000, &corev1.PluginToolProgressCallback{
		ExecutionId: "nt_1",
		PluginId:    "verdor-github",
		Headline:    "step 1",
	}); n != 0 {
		t.Fatalf("expected 0 delivered with no subscribers, got %d", n)
	}

	// 订阅者 1：全局节点级订阅（空 topics、空 session_id、空 plugin_ids），模拟 Desktop 主通道。
	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	stGlobal := newStubCallbackStream(ctx1)
	go func() {
		_ = bus.SubscribeCallbacks(&corev1.SubscribeCallbacksRequest{}, stGlobal)
	}()
	_ = waitCallbackFrame(t, stGlobal) // 心跳首帧

	// 订阅者 2：仅订阅 sess-1 + CALLBACK_TOPIC_PLUGIN_TOOL_PROGRESS + plugin_ids=["verdor-github"]。
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	stFiltered := newStubCallbackStream(ctx2)
	go func() {
		_ = bus.SubscribeCallbacks(&corev1.SubscribeCallbacksRequest{
			SessionId: "sess-1",
			Topics:    []corev1.CallbackTopic{corev1.CallbackTopic_CALLBACK_TOPIC_PLUGIN_TOOL_PROGRESS},
			PluginIds: []string{"verdor-github"},
		}, stFiltered)
	}()
	_ = waitCallbackFrame(t, stFiltered) // 心跳首帧

	// 订阅者 3：仅订阅其他话题（WORKSPACE_DIFF_CHANGED），绝不可收到插件进度帧。
	ctx3, cancel3 := context.WithCancel(context.Background())
	defer cancel3()
	stOtherTopic := newStubCallbackStream(ctx3)
	go func() {
		_ = bus.SubscribeCallbacks(&corev1.SubscribeCallbacksRequest{
			Topics: []corev1.CallbackTopic{corev1.CallbackTopic_CALLBACK_TOPIC_WORKSPACE_DIFF_CHANGED},
		}, stOtherTopic)
	}()
	_ = waitCallbackFrame(t, stOtherTopic) // 心跳首帧

	// 空 sessionID 即使存在全局订阅者也必须拦截短路，防止串流。
	if bus.HasPluginToolProgressSubscribers("", "verdor-github") {
		t.Fatal("empty sessionID must never match global subscriber")
	}
	if n := bus.PublishPluginToolProgress("", "turn-1", 1001, &corev1.PluginToolProgressCallback{
		ExecutionId: "nt_empty",
		PluginId:    "verdor-github",
	}); n != 0 {
		t.Fatalf("empty sessionID publish must return 0, got %d", n)
	}

	// 匹配 sess-1 + verdor-github：全局流 + 过滤流双双命中，其他话题流不命中。
	if !bus.HasPluginToolProgressSubscribers("sess-1", "verdor-github") {
		t.Fatal("expected matching subscribers for sess-1 + verdor-github")
	}
	pct := int32(45)
	delivered := bus.PublishPluginToolProgress("sess-1", "turn-9", 2000, &corev1.PluginToolProgressCallback{
		ExecutionId: "nt_ok",
		PluginId:    "verdor-github",
		Seq:         1,
		Headline:    "正在查询 PR 检查",
		Percent:     &pct,
	})
	if delivered != 2 {
		t.Fatalf("expected 2 delivered subscribers, got %d", delivered)
	}

	fGlobal := waitCallbackFrame(t, stGlobal)
	fFiltered := waitCallbackFrame(t, stFiltered)
	if fGlobal.GetTopic() != corev1.CallbackTopic_CALLBACK_TOPIC_PLUGIN_TOOL_PROGRESS ||
		fGlobal.GetSessionId() != "sess-1" || fGlobal.GetTurnId() != "turn-9" ||
		fGlobal.GetPluginToolProgress().GetPercent() != 45 {
		t.Fatalf("unexpected global progress frame: %+v", fGlobal)
	}
	if fFiltered.GetPluginToolProgress().GetExecutionId() != "nt_ok" {
		t.Fatalf("unexpected filtered progress frame: %+v", fFiltered)
	}

	// 另一插件 ID（other-plug）仅命中全局流，不命中 plugin_ids=["verdor-github"] 的过滤流。
	if n := bus.PublishPluginToolProgress("sess-1", "turn-9", 2001, &corev1.PluginToolProgressCallback{
		ExecutionId: "nt_other",
		PluginId:    "other-plug",
		Seq:         1,
		Headline:    "other plugin",
	}); n != 1 {
		t.Fatalf("expected 1 delivered for other-plug (global only), got %d", n)
	}
	_ = waitCallbackFrame(t, stGlobal)

	select {
	case extra := <-stFiltered.ch:
		t.Fatalf("filtered subscriber should not receive other plugin frame: %+v", extra)
	case extra := <-stOtherTopic.ch:
		t.Fatalf("workspace-diff subscriber should not receive plugin progress frame: %+v", extra)
	case <-time.After(60 * time.Millisecond):
	}
}

func TestCallbackBusPluginToolProgressDropOldestOnFullQueue(t *testing.T) {
	bus := NewCallbackBus("epoch-drop", time.Hour)
	defer bus.Close()

	// 构造不消费通道的慢订阅者，直接检验 128 槽有界队列满载丢旧保新不阻塞。
	sub := &callbackSubscriber{
		id:         1,
		topicAllow: map[corev1.CallbackTopic]struct{}{corev1.CallbackTopic_CALLBACK_TOPIC_PLUGIN_TOOL_PROGRESS: {}},
		ch:         make(chan *corev1.CallbackFrame, callbackSubscriberQueueSize),
	}
	bus.mu.Lock()
	bus.subs[sub.id] = sub
	bus.mu.Unlock()

	const total = 200
	for i := 1; i <= total; i++ {
		n := bus.PublishPluginToolProgress("sess-drop", "turn-1", int64(i), &corev1.PluginToolProgressCallback{
			ExecutionId: "nt_burst",
			PluginId:    "verdor-github",
			Seq:         uint64(i),
			Headline:    "burst",
		})
		if n != 1 {
			t.Fatalf("publish #%d expected delivered=1, got %d", i, n)
		}
	}

	if got := len(sub.ch); got != callbackSubscriberQueueSize {
		t.Fatalf("expected bounded queue size %d, got %d", callbackSubscriberQueueSize, got)
	}
	var seqs []uint64
	for len(sub.ch) > 0 {
		f := <-sub.ch
		seqs = append(seqs, f.GetPluginToolProgress().GetSeq())
	}
	if seqs[0] != uint64(total-callbackSubscriberQueueSize+1) || seqs[len(seqs)-1] != total {
		t.Fatalf("expected oldest dropped and latest preserved [%d..%d], got [%d..%d]",
			total-callbackSubscriberQueueSize+1, total, seqs[0], seqs[len(seqs)-1])
	}
}
