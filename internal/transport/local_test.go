package transport

import (
	"errors"
	"runtime"
	"strings"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestValidateNamedPipePathAndLocalTransportName(t *testing.T) {
	if runtime.GOOS == "windows" {
		if got := LocalTransportName(); got != "npipe" {
			t.Fatalf("LocalTransportName() = %q, want npipe", got)
		}
	} else {
		if got := LocalTransportName(); got != "unix" {
			t.Fatalf("LocalTransportName() = %q, want unix", got)
		}
	}

	if err := ValidateNamedPipePath(`\\.\pipe\verdor-d-0123456789abcdef`); err != nil {
		t.Fatalf("valid named pipe rejected: %v", err)
	}
	for _, bad := range []string{
		"",
		`\\.\pipe\`,
		"//./pipe/verdor-d-abc",
		`C:\Users\32841\.verdor\daemon\d.sock`,
		`\\.\pipe\dir\name`,
		`\\.\pipe\a/b`,
		`\\.\pipe\..escape`,
		`\\.\pipe\bad` + "\x07bell",
	} {
		if err := ValidateNamedPipePath(bad); !errors.Is(err, contracts.ErrInvalidArgument) {
			t.Fatalf("ValidateNamedPipePath(%q) = %v, want ErrInvalidArgument", bad, err)
		}
	}
	tooLong := `\\.\pipe\` + strings.Repeat("x", MaxNamedPipePathChars)
	if err := ValidateNamedPipePath(tooLong); !errors.Is(err, contracts.ErrSocketPathTooLong) {
		t.Fatalf("ValidateNamedPipePath(tooLong) = %v, want ErrSocketPathTooLong", err)
	}
}
