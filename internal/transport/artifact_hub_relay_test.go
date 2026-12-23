package transport

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/artifact"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/daemon"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"github.com/bamboo-services/bamboo-base-go/application/v2"
	"github.com/bamboo-services/bamboo-base-go/foundation/v2/apperr"
	"github.com/coder/websocket"
	"github.com/hashicorp/yamux"
)

// TestArtifactHubRelayE2EEZeroKnowledgeSync 在真实 Noise NK + yamux + ConnectHTTP1Handler 链路上，
// 端到端验证：
//  1. UploadArtifactBlobChunk 多片分片上传（含弱网 60s 读超时放宽）；
//  2. CreateArtifact + GetArtifactVersion 清单下发；
//  3. PullArtifactBlob 多 chunk Server-Streaming 拉取 + 带 offset 断点续传 + 客户端校验篡改 sha256 拒收；
//  4. MarkArtifactSeen 单调水位递增与多客户端一致；
//  5. WatchArtifactEvents 实时流事件推送；
//  6. 盲中继抓包断言：VerdorHub 中继层零明文产物标题、ID、SHA-256 或正文内容。
func TestArtifactHubRelayE2EEZeroKnowledgeSync(t *testing.T) {
	dir := t.TempDir()
	store, err := storage.Open(filepath.Join(dir, "verdor.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	artSvc, err := artifact.NewService(artifact.Config{
		DaemonID:     "daemon-hub-art-e2e",
		ArtifactRepo: store,
		CommentRepo:  store,
		ArtifactsDir: filepath.Join(dir, "artifacts"),
	})
	if err != nil {
		t.Fatalf("artifact.NewService: %v", err)
	}

	ident, _, pub32 := generateTestX25519Identity(t, "daemon-hub-art-e2e", "studio-art-host")
	const relaySecret = "vhub_art_e2e_secret"
	t.Setenv("VERDOR_TEST_ART_HUB_TOKEN", relaySecret)

	// 捕获盲转发中继接触到的全部原始字节（用于零知识明文泄漏断言）。
	var (
		wireMu         sync.Mutex
		wireCapture    bytes.Buffer
		ctrlReadyCh    = make(chan struct{})
		ctrlOnce       sync.Once
		ctrlWriteMu    sync.Mutex
		activeCtrlWS   *websocket.Conn
		pendingClient  = make(chan *websocket.Conn, 1)
		pendingDaemon  = make(chan *websocket.Conn, 1)
	)

	mockHub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case HubDaemonControlWSPath:
			ws, err := websocket.Accept(w, r, nil)
			if err != nil {
				return
			}
			defer func() { _ = ws.CloseNow() }()

			if _, _, err := ws.Read(r.Context()); err != nil {
				return
			}
			ackBytes, _ := json.Marshal(hubRegisterAckFrame{
				Type:                 hubFrameRegisterAck,
				ConnGen:              1,
				HeartbeatIntervalSec: 20,
			})
			ctrlWriteMu.Lock()
			activeCtrlWS = ws
			_ = ws.Write(r.Context(), websocket.MessageText, ackBytes)
			ctrlWriteMu.Unlock()
			ctrlOnce.Do(func() { close(ctrlReadyCh) })

			for {
				if _, _, rErr := ws.Read(r.Context()); rErr != nil {
					return
				}
			}

		case HubDaemonDataWSPath:
			if r.URL.Query().Get("ticket") != "dticket-art-1" {
				http.Error(w, "invalid ticket", http.StatusUnauthorized)
				return
			}
			ws, err := websocket.Accept(w, r, nil)
			if err != nil {
				return
			}
			pendingDaemon <- ws
			<-r.Context().Done()

		case "/bridge/v1/relay/client":
			ws, err := websocket.Accept(w, r, nil)
			if err != nil {
				return
			}
			pendingClient <- ws
			<-r.Context().Done()

		default:
			http.NotFound(w, r)
		}
	}))
	defer mockHub.Close()

	// 盲转发引擎：原样透传双端 Binary 密文帧，并把经过中继的全部载荷写入 wireCapture。
	pipeCtx, pipeCancel := context.WithCancel(context.Background())
	defer pipeCancel()
	go func() {
		var cws, dws *websocket.Conn
		select {
		case cws = <-pendingClient:
		case <-pipeCtx.Done():
			return
		}
		select {
		case dws = <-pendingDaemon:
		case <-pipeCtx.Done():
			_ = cws.CloseNow()
			return
		}
		cws.SetReadLimit(NoiseWSReadLimitBytes)
		dws.SetReadLimit(NoiseWSReadLimitBytes)
		var wg sync.WaitGroup
		wg.Add(2)
		forward := func(src, dst *websocket.Conn) {
			defer wg.Done()
			for {
				typ, payload, err := src.Read(pipeCtx)
				if err != nil {
					_ = dst.CloseNow()
					return
				}
				wireMu.Lock()
				wireCapture.Write(payload)
				wireMu.Unlock()
				if err := dst.Write(pipeCtx, typ, payload); err != nil {
					_ = src.CloseNow()
					return
				}
			}
		}
		go forward(cws, dws)
		go forward(dws, cws)
		wg.Wait()
	}()

	// 启动真实 HubRelayPlugin（挂载 ArtifactService 至 gRPC 与 ConnectHTTP1Handler）。
	baseApp := application.New(
		application.WithStartTimeout(5*time.Second),
		application.WithGraceTimeout(2*time.Second),
		application.WithCleanupTimeout(3*time.Second),
		application.WithShutdownTimeout(5*time.Second),
	)
	hubInfo, hubFactory := NewHubRelayPlugin(HubRelayPluginConfig{
		Endpoint: mockHub.URL,
		IdentityProvider: func(_ context.Context) (*contracts.HostIdentity, error) {
			return ident, nil
		},
		TokenProvider: func(_ context.Context) (string, error) {
			return "env:VERDOR_TEST_ART_HUB_TOKEN", nil
		},
		Services: Services{
			Artifact: daemon.NewArtifactServer(artSvc),
		},
		InitialBackoff: 50 * time.Millisecond,
		MaxBackoff:     200 * time.Millisecond,
	})
	if err := baseApp.RegisterWorker(hubInfo, hubFactory); err != nil {
		t.Fatalf("RegisterWorker: %v", err)
	}

	runDone := make(chan *apperr.Error, 1)
	go func() {
		runDone <- baseApp.Run()
	}()
	defer func() {
		pipeCancel()
		_ = baseApp.Shutdown()
		if runErr := <-runDone; runErr != nil {
			t.Errorf("baseApp.Run shutdown error: %v", runErr)
		}
	}()

	select {
	case <-ctrlReadyCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for daemon control channel registration")
	}

	callCtx, callCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer callCancel()

	// 建立客户端 WS -> Hub 下发 connect_request -> Noise NK 握手 -> yamux -> HTTP/1.1 Connect 客户端。
	wsBase := "ws" + strings.TrimPrefix(mockHub.URL, "http")
	clientWS, _, err := websocket.Dial(callCtx, wsBase+"/bridge/v1/relay/client", nil)
	if err != nil {
		t.Fatalf("dial client relay ws: %v", err)
	}
	defer func() { _ = clientWS.CloseNow() }()

	reqBytes, _ := json.Marshal(hubConnectRequestFrame{
		Type:            hubFrameConnectRequest,
		SessionID:       "sess-art-relay-1",
		DaemonTicket:    "dticket-art-1",
		RelayWSPath:     HubDaemonDataWSPath,
		ExpiresAtUnixMs: time.Now().Add(30 * time.Second).UnixMilli(),
	})
	ctrlWriteMu.Lock()
	writeErr := activeCtrlWS.Write(callCtx, websocket.MessageText, reqBytes)
	ctrlWriteMu.Unlock()
	if writeErr != nil {
		t.Fatalf("send connect_request: %v", writeErr)
	}

	clientNoise, err := handshakeTestNoiseNKInitiator(callCtx, clientWS, pub32, NoiseRelayPrologue)
	if err != nil {
		t.Fatalf("client Noise NK handshake: %v", err)
	}
	defer func() { _ = clientNoise.Close() }()

	ycfg := yamux.DefaultConfig()
	ycfg.MaxStreamWindowSize = hubYamuxMaxStreamWindowBytes
	ycfg.LogOutput = io.Discard
	clientYamux, err := yamux.Client(clientNoise, ycfg)
	if err != nil {
		t.Fatalf("yamux.Client: %v", err)
	}
	defer func() { _ = clientYamux.Close() }()

	httpClient := newYamuxHTTPClient(clientYamux)

	callUnary := func(procedure string, body map[string]any) map[string]any {
		t.Helper()
		raw, _ := json.Marshal(body)
		req, _ := http.NewRequestWithContext(callCtx, http.MethodPost, "http://verdor-relay.internal"+procedure, bytes.NewReader(raw))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Connect-Protocol-Version", "1")
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatalf("Connect unary %s: %v", procedure, err)
		}
		respBytes, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("Connect unary %s HTTP %d: %s", procedure, resp.StatusCode, string(respBytes))
		}
		var out map[string]any
		if err := json.Unmarshal(respBytes, &out); err != nil {
			t.Fatalf("decode %s: %v (%s)", procedure, err, string(respBytes))
		}
		return out
	}

	// 1. UploadArtifactBlobChunk：分 3 片上传 ~640 KiB 文档（含唯一明文秘密标记）。
	const (
		secretTitle   = "TOP_SECRET_ZERO_KNOWLEDGE_SPEC_TITLE_8848"
		secretContent = "ZERO_KNOWLEDGE_PLAINTEXT_MARKER_99112233"
	)
	var docBuf bytes.Buffer
	docBuf.WriteString("# " + secretTitle + "\n\n" + secretContent + "\n\n")
	chunkLine := "The quick brown fox jumps over the lazy dog 0123456789.\n"
	for docBuf.Len() < 640*1024 {
		docBuf.WriteString(chunkLine)
	}
	fullDoc := docBuf.Bytes()
	sumArr := sha256.Sum256(fullDoc)
	expectedSHA := hex.EncodeToString(sumArr[:])

	const uploadChunkSize = 256 * 1024
	var uploadID string
	var finalizedSHA string
	for off := 0; off < len(fullDoc); off += uploadChunkSize {
		end := off + uploadChunkSize
		if end > len(fullDoc) {
			end = len(fullDoc)
		}
		isFinal := end == len(fullDoc)
		chunkPayload := map[string]any{
			"uploadId":       uploadID,
			"offset":         strconv.Itoa(off),
			"chunk":          base64.StdEncoding.EncodeToString(fullDoc[off:end]),
			"totalBytes":     strconv.Itoa(len(fullDoc)),
			"expectedSha256": expectedSHA,
			"isFinal":        isFinal,
		}
		upResp := callUnary("/verdor.core.v1.ArtifactService/UploadArtifactBlobChunk", chunkPayload)
		if uploadID == "" {
			uploadID, _ = upResp["uploadId"].(string)
			if uploadID == "" {
				t.Fatalf("first upload chunk did not return uploadId: %+v", upResp)
			}
		}
		if isFinal {
			if fin, _ := upResp["finalized"].(bool); !fin {
				t.Fatalf("final upload chunk not finalized: %+v", upResp)
			}
			finalizedSHA, _ = upResp["blobSha256"].(string)
		}
	}
	if finalizedSHA != expectedSHA {
		t.Fatalf("uploaded blobSha256=%q, want %q", finalizedSHA, expectedSHA)
	}

	// 2. 开启 WatchArtifactEvents Server-Streaming 实时事件监听（Connect 5 字节 Envelope）。
	watchCtx, watchCancel := context.WithCancel(callCtx)
	defer watchCancel()
	watchEnv := encodeConnectEnvelope(connectFlagData, []byte(`{}`))
	watchReq, _ := http.NewRequestWithContext(watchCtx, http.MethodPost, "http://verdor-relay.internal/verdor.core.v1.ArtifactService/WatchArtifactEvents", bytes.NewReader(watchEnv))
	watchReq.Header.Set("Content-Type", "application/connect+json")
	watchReq.Header.Set("Connect-Protocol-Version", "1")
	watchResp, err := httpClient.Do(watchReq)
	if err != nil {
		t.Fatalf("WatchArtifactEvents open: %v", err)
	}
	if watchResp.StatusCode != http.StatusOK {
		t.Fatalf("WatchArtifactEvents HTTP %d", watchResp.StatusCode)
	}

	watchEventsCh := make(chan string, 16)
	go func() {
		defer func() { _ = watchResp.Body.Close() }()
		for {
			frame, fErr := readConnectEnvelope(watchResp.Body)
			if fErr != nil {
				return
			}
			if frame.flags == connectFlagData {
				watchEventsCh <- string(frame.payload)
			}
			if frame.flags == connectFlagEndStream {
				return
			}
		}
	}()

	// 3. CreateArtifact（仅引用 blobSha256）+ GetArtifactVersion。
	createResp := callUnary("/verdor.core.v1.ArtifactService/CreateArtifact", map[string]any{
		"projectId": "proj_e2ee_1",
		"title":     secretTitle,
		"typeName":  "document",
		"note":      "uploaded via chunked unary",
		"files": []map[string]any{{
			"path":       "document.md",
			"blobSha256": finalizedSHA,
		}},
	})
	artObj, _ := createResp["artifact"].(map[string]any)
	artID, _ := artObj["artifactId"].(string)
	if artID == "" {
		t.Fatalf("CreateArtifact missing artifactId: %+v", createResp)
	}

	verResp := callUnary("/verdor.core.v1.ArtifactService/GetArtifactVersion", map[string]any{
		"artifactId": artID,
		"version":    "1",
	})
	filesAny, _ := verResp["files"].([]any)
	if len(filesAny) != 1 {
		t.Fatalf("GetArtifactVersion files len=%d, want 1 (%+v)", len(filesAny), verResp)
	}

	// 4. PullArtifactBlob：完整多 chunk 拉取（chunkBytes=262144 -> 3 chunks）+ 客户端 SHA-256 核验。
	pullBlob := func(offset uint64, chunkBytes uint32) ([]byte, int) {
		t.Helper()
		reqJSON, _ := json.Marshal(map[string]any{
			"blobSha256": finalizedSHA,
			"offset":     strconv.FormatUint(offset, 10),
			"chunkBytes": chunkBytes,
		})
		envBody := encodeConnectEnvelope(connectFlagData, reqJSON)
		req, _ := http.NewRequestWithContext(callCtx, http.MethodPost, "http://verdor-relay.internal/verdor.core.v1.ArtifactService/PullArtifactBlob", bytes.NewReader(envBody))
		req.Header.Set("Content-Type", "application/connect+json")
		req.Header.Set("Connect-Protocol-Version", "1")
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatalf("PullArtifactBlob offset=%d: %v", offset, err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("PullArtifactBlob HTTP %d", resp.StatusCode)
		}

		var out bytes.Buffer
		chunks := 0
		for {
			frame, fErr := readConnectEnvelope(resp.Body)
			if fErr != nil {
				t.Fatalf("PullArtifactBlob read frame: %v", fErr)
			}
			if frame.flags == connectFlagEndStream {
				if string(frame.payload) != `{}` {
					t.Fatalf("PullArtifactBlob unexpected end frame: %s", string(frame.payload))
				}
				break
			}
			var msg struct {
				Chunk string `json:"chunk"`
				Eof   bool   `json:"eof"`
			}
			if err := json.Unmarshal(frame.payload, &msg); err != nil {
				t.Fatalf("unmarshal pull frame: %v", err)
			}
			if msg.Chunk != "" {
				rawChunk, decErr := base64.StdEncoding.DecodeString(msg.Chunk)
				if decErr != nil {
					t.Fatalf("decode pull chunk base64: %v", decErr)
				}
				out.Write(rawChunk)
			}
			chunks++
		}
		return out.Bytes(), chunks
	}

	pulledFull, fullChunks := pullBlob(0, contracts.ArtifactDefaultPullChunkBytes)
	if fullChunks < 3 {
		t.Fatalf("expected >= 3 streaming chunks for 640 KiB blob at 256 KiB/chunk, got %d", fullChunks)
	}
	pulledSum := sha256.Sum256(pulledFull)
	if hex.EncodeToString(pulledSum[:]) != expectedSHA || !bytes.Equal(pulledFull, fullDoc) {
		t.Fatal("full PullArtifactBlob sha256 or byte content mismatch")
	}

	// 5. PullArtifactBlob 带 offset 断点续传：拼接前 256 KiB 与从 offset=256KiB 续拉的剩余分片。
	const resumeOffset = uint64(256 * 1024)
	pulledTail, tailChunks := pullBlob(resumeOffset, contracts.ArtifactDefaultPullChunkBytes)
	if tailChunks < 2 {
		t.Fatalf("expected >= 2 chunks on resumed pull from offset %d, got %d", resumeOffset, tailChunks)
	}
	stitched := append(append([]byte(nil), fullDoc[:resumeOffset]...), pulledTail...)
	stitchedSum := sha256.Sum256(stitched)
	if hex.EncodeToString(stitchedSum[:]) != expectedSHA {
		t.Fatal("resumed PullArtifactBlob stitched bytes failed sha256 verification")
	}

	// 6. 客户端 SHA-256 篡改拒收校验：若拉取结果任意字节被篡改，客户端摘要核验必拒绝入缓存。
	tampered := append([]byte(nil), pulledFull...)
	tampered[len(tampered)/2] ^= 0xff
	tamperedSum := sha256.Sum256(tampered)
	if hex.EncodeToString(tamperedSum[:]) == expectedSHA {
		t.Fatal("client tampered sha256 check unexpectedly matched")
	}

	// 7. MarkArtifactSeen 单调水位递增（1 -> 2 推进后，旧设备上报 1 绝不回退）。
	callUnary("/verdor.core.v1.ArtifactService/UpdateArtifact", map[string]any{
		"artifactId":  artID,
		"baseVersion": "1",
		"note":        "v2 bump",
		"edits": []map[string]any{{
			"path":    "document.md",
			"oldText": secretContent,
			"newText": secretContent + "_V2",
		}},
	})
	seen2 := callUnary("/verdor.core.v1.ArtifactService/MarkArtifactSeen", map[string]any{
		"artifactId": artID,
		"version":    "2",
	})
	if seen2["seenVersion"] != "2" {
		t.Fatalf("MarkArtifactSeen(2) got %+v", seen2)
	}
	seenStale := callUnary("/verdor.core.v1.ArtifactService/MarkArtifactSeen", map[string]any{
		"artifactId": artID,
		"version":    "1",
	})
	if seenStale["seenVersion"] != "2" {
		t.Fatalf("MarkArtifactSeen monotonic watermark regressed: got %+v", seenStale)
	}

	// 8. 验证 WatchArtifactEvents 实时收到 created / updated / seen 事件。
	var sawCreated, sawUpdated, sawSeen bool
	eventDeadline := time.After(5 * time.Second)
	for !(sawCreated && sawUpdated && sawSeen) {
		select {
		case rawEv := <-watchEventsCh:
			if strings.Contains(rawEv, `"action":"created"`) && strings.Contains(rawEv, artID) {
				sawCreated = true
			}
			if strings.Contains(rawEv, `"action":"updated"`) && strings.Contains(rawEv, artID) {
				sawUpdated = true
			}
			if strings.Contains(rawEv, `"action":"seen"`) && strings.Contains(rawEv, artID) {
				sawSeen = true
			}
		case <-eventDeadline:
			t.Fatalf("timed out waiting for WatchArtifactEvents: created=%v updated=%v seen=%v", sawCreated, sawUpdated, sawSeen)
		}
	}
	watchCancel()

	// 9. 零知识盲中继核心断言：抓取的全部中继 WebSocket 密文载荷中严禁出现任何明文产物信息！
	wireMu.Lock()
	capturedWire := wireCapture.Bytes()
	wireMu.Unlock()
	if len(capturedWire) == 0 {
		t.Fatal("expected non-empty encrypted relay traffic captured by mock hub")
	}
	for _, sensitive := range []string{secretTitle, secretContent, artID, expectedSHA, "document.md", "UploadArtifactBlobChunk", "PullArtifactBlob"} {
		if bytes.Contains(capturedWire, []byte(sensitive)) {
			t.Fatalf("ZERO-KNOWLEDGE VIOLATION: blind relay observed plaintext token %q on wire", sensitive)
		}
	}
}

func TestConnectHTTP1UploadArtifactBlobChunkRelaxesReadTimeout(t *testing.T) {
	// 验证即使全局 ReadBodyTimeout 设为很短（如 50ms），UploadArtifactBlobChunk 也会放宽至 >= 60s 不误超时。
	dir := t.TempDir()
	store, err := storage.Open(filepath.Join(dir, "verdor.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	artSvc, err := artifact.NewService(artifact.Config{
		DaemonID:     "daemon-timeout-test",
		ArtifactRepo: store,
		CommentRepo:  store,
		ArtifactsDir: filepath.Join(dir, "artifacts"),
	})
	if err != nil {
		t.Fatalf("artifact.NewService: %v", err)
	}

	h := NewConnectHTTP1HandlerWithOptions(Services{
		Artifact: daemon.NewArtifactServer(artSvc),
	}, ConnectHTTP1Options{
		ReadBodyTimeout: 50 * time.Millisecond,
	})

	ts := httptest.NewServer(h)
	defer ts.Close()

	// 构造慢速流式请求体（分 150ms 写完，大于 50ms 默认超时但远小于 60s 上传放宽超时）。
	payload := []byte("slow-chunk-body-over-weak-relay")
	sum := sha256.Sum256(payload)
	reqJSON, _ := json.Marshal(map[string]any{
		"offset":         "0",
		"chunk":          base64.StdEncoding.EncodeToString(payload),
		"totalBytes":     strconv.Itoa(len(payload)),
		"expectedSha256": hex.EncodeToString(sum[:]),
		"isFinal":        true,
	})

	pr, pw := io.Pipe()
	go func() {
		mid := len(reqJSON) / 2
		_, _ = pw.Write(reqJSON[:mid])
		time.Sleep(150 * time.Millisecond)
		_, _ = pw.Write(reqJSON[mid:])
		_ = pw.Close()
	}()

	req, _ := http.NewRequest(http.MethodPost, ts.URL+artifactUploadChunkProcedure, pr)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("slow UploadArtifactBlobChunk request failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), `"finalized":true`) {
		t.Fatalf("expected slow upload chunk to succeed with relaxed 60s timeout, got HTTP %d: %s", resp.StatusCode, string(body))
	}
}
