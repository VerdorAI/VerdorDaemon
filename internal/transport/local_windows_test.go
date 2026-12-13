//go:build windows

package transport

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"
)

func TestWindowsNamedPipeListenDialAndLiveRejection(t *testing.T) {
	pipePath := fmt.Sprintf(`\\.\pipe\verdor-test-np-%d-%d`, os.Getpid(), time.Now().UnixNano())

	ln, err := ListenLocalEndpoint(pipePath, UDSListenOptions{})
	if err != nil {
		t.Fatalf("ListenLocalEndpoint(%s): %v", pipePath, err)
	}
	defer func() { _ = ln.Close() }()

	// 同名管道被占用时，第二个监听器必须返回 ErrLiveSocketExists。
	if _, err := ListenLocalEndpoint(pipePath, UDSListenOptions{}); !errors.Is(err, ErrLiveSocketExists) {
		t.Fatalf("expected ErrLiveSocketExists for active named pipe, got %v", err)
	}

	accepted := make(chan error, 1)
	go func() {
		conn, acceptErr := ln.Accept()
		if acceptErr != nil {
			accepted <- acceptErr
			return
		}
		_ = conn.Close()
		accepted <- nil
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	client, err := DialLocalEndpoint(ctx, pipePath)
	if err != nil {
		t.Fatalf("DialLocalEndpoint(%s): %v", pipePath, err)
	}
	_ = client.Close()

	if err := <-accepted; err != nil {
		t.Fatalf("Accept failed: %v", err)
	}
}
