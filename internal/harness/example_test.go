package harness_test

import (
	"context"
	"errors"
	"fmt"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/harness"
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
	// acp available=false reason=binary not installed
	// pi available=true reason=
	// opened=demo-s1 rejected=true
}

func ExampleHarnessKindKey() {
	key, ok := harness.HarnessKindKey(corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE)
	unknownKey, unknownOK := harness.HarnessKindKey(corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED)
	fmt.Printf("%s %v | %q %v\n", key, ok, unknownKey, unknownOK)
	// Output:
	// claude_code true | "" false
}
