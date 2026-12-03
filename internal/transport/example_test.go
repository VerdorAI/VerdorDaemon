package transport_test

import (
	"crypto/tls"
	"errors"
	"fmt"
	"strings"

	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/transport"
)

func ExampleValidateUnixSocketPath() {
	okErr := transport.ValidateUnixSocketPath("/tmp/zephyr-demo.sock")
	emptyErr := transport.ValidateUnixSocketPath("")
	tooLongErr := transport.ValidateUnixSocketPath("/tmp/" + strings.Repeat("a", 100) + ".sock")

	fmt.Println("valid:", okErr == nil)
	fmt.Println("empty:", errors.Is(emptyErr, contracts.ErrInvalidArgument))
	fmt.Println("too_long:", errors.Is(tooLongErr, contracts.ErrSocketPathTooLong))
	// Output:
	// valid: true
	// empty: true
	// too_long: true
}

func ExampleDefaultServerOptions() {
	opts := transport.DefaultServerOptions()
	fmt.Println("options_count:", len(opts))
	// Output:
	// options_count: 3
}

func ExampleClientTLSConfigWithPin() {
	cfg := transport.ClientTLSConfigWithPin("AA:BB:CC:DD")
	fmt.Println("tls13:", cfg.MinVersion == tls.VersionTLS13)
	fmt.Println("alpn:", cfg.NextProtos)
	// Output:
	// tls13: true
	// alpn: [h2]
}
