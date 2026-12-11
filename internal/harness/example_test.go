package harness_test

import (
	"context"
	"errors"
	"fmt"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

type demoDriver struct {
	kind      corev1.HarnessKind // 引擎类型枚举
	available bool               // 是否声明当前宿主机可用
}

func (d *demoDriver) Kind() corev1.HarnessKind { return d.kind }

func (d *demoDriver) Probe(_ context.Context, _ *contracts.HarnessConfigEntry) *corev1.HarnessInfo {
	reason := ""
	if !d.available {
		reason = "binary not installed"
	}
	return &corev1.HarnessInfo{
		Kind:              d.kind,
		DisplayName:       "Demo " + d.kind.String(),
		Available:         d.available,
		UnavailableReason: reason,
		Protocol:          "demo",
		Capabilities: &corev1.HarnessCapabilities{
			SupportsStreaming: true,
		},
	}
}

func (d *demoDriver) Open(_ context.Context, opts contracts.OpenSessionOptions, _ *contracts.HarnessConfigEntry, _ harness.DriverDeps) (contracts.HarnessSession, error) {
	return &demoSession{kind: d.kind, extID: "demo-" + opts.SessionID, events: make(chan contracts.CanonicalEvent)}, nil
}

type demoSession struct {
	kind   corev1.HarnessKind            // 引擎类型
	extID  string                        // 外部会话标识
	events chan contracts.CanonicalEvent // 规范化事件通道
}

func (s *demoSession) Kind() corev1.HarnessKind { return s.kind }
func (s *demoSession) Capabilities() *corev1.HarnessCapabilities {
	return &corev1.HarnessCapabilities{SupportsStreaming: true}
}
func (s *demoSession) ExternalSessionID() string { return s.extID }
func (s *demoSession) StartTurn(_ context.Context, in contracts.TurnInput) (contracts.TurnHandle, error) {
	return contracts.TurnHandle{TurnID: in.TurnID, ExternalSessionID: s.extID}, nil
}
func (s *demoSession) Steer(_ context.Context, _ string) error    { return contracts.ErrUnsupported }
func (s *demoSession) FollowUp(_ context.Context, _ string) error { return contracts.ErrUnsupported }
func (s *demoSession) Interrupt(_ context.Context, _, _ string) error {
	return nil
}
func (s *demoSession) ResolveApproval(_ context.Context, _ string, _ contracts.ApprovalDecision) error {
	return contracts.ErrUnsupported
}
func (s *demoSession) Events() <-chan contracts.CanonicalEvent { return s.events }
func (s *demoSession) Close(_ context.Context) error {
	close(s.events)
	return nil
}

func ExampleNewRegistry() {
	ctx := context.Background()
	reg := harness.NewRegistry(
		harness.DriverDeps{},
		&demoDriver{kind: corev1.HarnessKind_HARNESS_KIND_PI, available: true},
		&demoDriver{kind: corev1.HarnessKind_HARNESS_KIND_ACP, available: false},
	)

	infos, err := reg.ListHarnesses(ctx, false)
	if err != nil {
		return
	}
	for _, info := range infos {
		fmt.Printf("%s available=%v reason=%s\n", info.Id, info.Available, info.UnavailableReason)
	}

	sess, err := reg.OpenSession(ctx, contracts.OpenSessionOptions{
		SessionID:   "s1",
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_PI,
	})
	if err != nil {
		return
	}
	defer func() { _ = sess.Close(ctx) }()

	_, missingErr := reg.OpenSession(ctx, contracts.OpenSessionOptions{
		SessionID:   "s2",
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP,
	})
	fmt.Printf("opened=%s rejected=%v\n", sess.ExternalSessionID(), errors.Is(missingErr, contracts.ErrPreconditionFailed))
	// Output:
	// pi available=true reason=
	// acp available=false reason=binary not installed
	// opened=demo-s1 rejected=true
}

func ExampleHarnessKindKey() {
	key, ok := harness.HarnessKindKey(corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE)
	unknownKey, unknownOK := harness.HarnessKindKey(corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED)
	fmt.Printf("%s %v | %q %v\n", key, ok, unknownKey, unknownOK)
	// Output:
	// claude_code true | "" false
}

func ExampleEventEmitter() {
	em := harness.NewEventEmitter(8)
	em.SetExternalSessionID("ext-42")
	em.BeginTurn("turn-1")
	em.EmitText("item-1", "hello ")
	em.EmitFinalTextIfEmpty("item-1", "duplicate-full-text")
	em.EmitSettled(corev1.TurnStatus_TURN_STATUS_COMPLETED, "")
	em.EmitSettled(corev1.TurnStatus_TURN_STATUS_COMPLETED, "")
	em.Close()

	for ev := range em.Events() {
		fmt.Printf("%s turn=%s ext=%s text=%q status=%s\n", ev.Kind, ev.TurnID, ev.ExternalSessionID, ev.TextDelta, ev.TurnStatus)
	}
	// Output:
	// text_delta turn=turn-1 ext=ext-42 text="hello " status=TURN_STATUS_UNSPECIFIED
	// turn_settled turn=turn-1 ext=ext-42 text="" status=TURN_STATUS_COMPLETED
}

type demoStrategy struct {
	name string
}

func (s *demoStrategy) Name() string { return s.name }

func (s *demoStrategy) Probe(_ context.Context, _ *contracts.HarnessConfigEntry) *corev1.HarnessInfo {
	return &corev1.HarnessInfo{
		Available:    true,
		Protocol:     s.name,
		Capabilities: &corev1.HarnessCapabilities{SupportsStreaming: true},
	}
}

func (s *demoStrategy) Open(_ context.Context, opts contracts.OpenSessionOptions, _ *contracts.HarnessConfigEntry, _ harness.DriverDeps) (contracts.HarnessSession, error) {
	return &demoSession{kind: opts.HarnessKind, extID: s.name + "-" + opts.SessionID, events: make(chan contracts.CanonicalEvent)}, nil
}

func ExampleNewStrategyDriver() {
	ctx := context.Background()
	drv := harness.NewStrategyDriver(
		corev1.HarnessKind_HARNESS_KIND_CODEX,
		"acp",
		nil,
		&demoStrategy{name: "acp"},
		&demoStrategy{name: "rpc"},
	)

	reg := harness.NewRegistry(harness.DriverDeps{}, drv)
	sess, err := reg.OpenSession(ctx, contracts.OpenSessionOptions{
		SessionID:      "s1",
		HarnessKind:    corev1.HarnessKind_HARNESS_KIND_CODEX,
		HarnessOptions: map[string]string{"protocol": "rpc"},
	})
	if err != nil {
		return
	}
	defer func() { _ = sess.Close(ctx) }()

	fmt.Println(sess.ExternalSessionID())
	// Output:
	// rpc-s1
}
