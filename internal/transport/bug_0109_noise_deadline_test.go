package transport

import (
	"context"
	"crypto/rand"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/flynn/noise"
)

func TestBug0109_NoiseConnSetReadDeadlineInterruptsBlockedRead(t *testing.T) {
	staticKP, err := noise.DH25519.GenerateKeypair(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKeypair: %v", err)
	}

	serverConnCh := make(chan *NoiseNKResponderConn, 1)
	serverErrCh := make(chan error, 1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := websocket.Accept(w, r, nil)
		if err != nil {
			serverErrCh <- err
			return
		}
		conn, err := HandshakeNoiseNKResponder(r.Context(), ws, staticKP.Private, staticKP.Public)
		if err != nil {
			serverErrCh <- err
			return
		}
		serverConnCh <- conn
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	dialCtx, dialCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer dialCancel()
	clientWS, _, err := websocket.Dial(dialCtx, wsURL, nil)
	if err != nil {
		t.Fatalf("websocket.Dial: %v", err)
	}
	defer func() { _ = clientWS.CloseNow() }()

	// Initiator 完成 Noise NK 握手后保持静默，不发送任何数据帧
	hs, err := noise.NewHandshakeState(noise.Config{
		CipherSuite: noiseRelayCipherSuite,
		Random:      rand.Reader,
		Pattern:     noise.HandshakeNK,
		Initiator:   true,
		Prologue:    []byte(NoiseRelayPrologue),
		PeerStatic:  staticKP.Public,
	})
	if err != nil {
		t.Fatalf("NewHandshakeState: %v", err)
	}
	msg1, _, _, err := hs.WriteMessage(nil, nil)
	if err != nil {
		t.Fatalf("WriteMessage msg1: %v", err)
	}
	if err := clientWS.Write(dialCtx, websocket.MessageBinary, msg1); err != nil {
		t.Fatalf("send msg1: %v", err)
	}
	_, msg2, err := clientWS.Read(dialCtx)
	if err != nil {
		t.Fatalf("read msg2: %v", err)
	}
	if _, _, _, err := hs.ReadMessage(nil, msg2); err != nil {
		t.Fatalf("ReadMessage msg2: %v", err)
	}

	var conn *NoiseNKResponderConn
	select {
	case conn = <-serverConnCh:
	case err := <-serverErrCh:
		t.Fatalf("server handshake error: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for responder conn")
	}
	defer func() { _ = conn.Close() }()

	// 在无截止期状态下阻塞 Read，随后另一协程调用 SetReadDeadline(time.Now())，必须立即返回 os.ErrDeadlineExceeded
	readDone := make(chan error, 1)
	go func() {
		buf := make([]byte, 32)
		_, rerr := conn.Read(buf)
		readDone <- rerr
	}()

	time.Sleep(40 * time.Millisecond)
	start := time.Now()
	if err := conn.SetReadDeadline(time.Now()); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}

	select {
	case rerr := <-readDone:
		if !errors.Is(rerr, os.ErrDeadlineExceeded) {
			t.Fatalf("expected os.ErrDeadlineExceeded, got %v", rerr)
		}
		if time.Since(start) > 500*time.Millisecond {
			t.Fatalf("SetReadDeadline took too long to interrupt blocked Read: %v", time.Since(start))
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("blocked Read was not interrupted by SetReadDeadline(time.Now())")
	}
}
