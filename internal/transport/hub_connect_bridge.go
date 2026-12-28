package transport

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	_ "google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出 Connect HTTP/1.1 JSON Bridge 配置与处理器
// ==============================

// ConnectHTTP1Options 配置 [ConnectHTTP1Handler] 的消息体积上限、请求体读期限与日志器。
type ConnectHTTP1Options struct {
	// MaxRecvMsgBytes 限制单条入站 Unary 或 Server-Streaming 请求消息的最大字节数；
	// 非正数时默认与 [DefaultServerOptions] 一致（64 MiB）。
	MaxRecvMsgBytes int64
	// ReadBodyTimeout 限制单条入站请求体的最长读取时间；
	// 非正数时默认 30 秒，请求体读完后立即清除连接读期限以放行长连接推流。
	ReadBodyTimeout time.Duration
	// Logger 为可选结构化日志器；为空时静默不输出额外调试日志。
	Logger *slog.Logger
	// Origin 标识通过本桥接处理器进入的传输来源；为空时默认使用 [OriginHubRelay]。
	Origin RequestOrigin
	// SettingsLocaleProvider 返回节点持久化的默认顶层语言偏好（供未携带 x-verdor-locale 的请求兜底）。
	SettingsLocaleProvider rpcerr.SettingsLocaleProvider
}

// ConnectHTTP1Handler 基于 Go 标准库 `net/http` 与 `protojson` 实现零新增第三方依赖的
// Connect Protocol v1 JSON 桥接处理器，直接复用到同一份 [Services]（全部 13 个公共 `verdor.core.v1` 服务）
// 的生成 `grpc.ServiceDesc` 分派入口：
//   - Unary RPC：承接 `POST /verdor.core.v1.<Service>/<Method>`（`application/json`），
//     使用 Proto3 标准 lowerCamelCase JSON 编解码与 Connect v1 错误码/HTTP 状态码映射；
//   - Server-Streaming RPC（`WatchNotices`、`WatchSession`、`CreateSessionStream`、`WatchBackground`）：
//   - 当请求 `Content-Type` 为 `application/connect+json` 时，按标准 Connect Protocol v1 5 字节大端 Envelope 帧
//     解析请求并流式写出 `flags=0x00` 数据帧与 `flags=0x02` End-Stream 帧（每帧实时 `Flusher.Flush()`）；
//   - 当请求 `Content-Type` 为 `application/json` 时，兼容现有 Web 适配器的裸 JSON 请求与 `application/x-ndjson` 实时逐行推流；
//   - 客户端断开或 `yamux` Stream 收到 `RST` 时通过 `r.Context()` 立即取消下游业务流，杜绝 goroutine 泄漏。
type ConnectHTTP1Handler struct {
	unaryRoutes     map[string]connectUnaryRoute
	streamRoutes    map[string]connectStreamRoute
	maxRecvMsgBytes int64
	readBodyTimeout time.Duration
	logger          *slog.Logger
	origin          RequestOrigin
	settingsLocale  rpcerr.SettingsLocaleProvider
}

var _ http.Handler = (*ConnectHTTP1Handler)(nil)

// NewConnectHTTP1Handler 使用默认选项构造覆盖 svcs 中全部非 nil `verdor.core.v1` 服务的 [ConnectHTTP1Handler]。
func NewConnectHTTP1Handler(svcs Services) *ConnectHTTP1Handler {
	return NewConnectHTTP1HandlerWithOptions(svcs, ConnectHTTP1Options{})
}

// NewConnectHTTP1HandlerWithOptions 按给定 opts 构造覆盖 svcs 中全部非 nil `verdor.core.v1` 服务的 [ConnectHTTP1Handler]。
func NewConnectHTTP1HandlerWithOptions(svcs Services, opts ConnectHTTP1Options) *ConnectHTTP1Handler {
	maxRecv := opts.MaxRecvMsgBytes
	if maxRecv <= 0 {
		maxRecv = defaultMaxRecvMsgBytes
	}
	readBodyTimeout := opts.ReadBodyTimeout
	if readBodyTimeout <= 0 {
		readBodyTimeout = defaultConnectReadBodyTimeout
	}

	origin := opts.Origin
	if origin == OriginUnknown {
		origin = OriginHubRelay
	}

	h := &ConnectHTTP1Handler{
		unaryRoutes:     make(map[string]connectUnaryRoute),
		streamRoutes:    make(map[string]connectStreamRoute),
		maxRecvMsgBytes: maxRecv,
		readBodyTimeout: readBodyTimeout,
		logger:          opts.Logger,
		origin:          origin,
		settingsLocale:  opts.SettingsLocaleProvider,
	}

	if svcs.Node != nil {
		h.registerService(&corev1.NodeService_ServiceDesc, svcs.Node)
	}
	if svcs.Notice != nil {
		h.registerService(&corev1.NoticeService_ServiceDesc, svcs.Notice)
	}
	if svcs.Callback != nil {
		h.registerService(&corev1.CallbackService_ServiceDesc, svcs.Callback)
	}
	if svcs.Session != nil {
		h.registerService(&corev1.SessionService_ServiceDesc, svcs.Session)
	}
	if svcs.Background != nil {
		h.registerService(&corev1.BackgroundService_ServiceDesc, svcs.Background)
	}
	if svcs.Workspace != nil {
		h.registerService(&corev1.WorkspaceService_ServiceDesc, svcs.Workspace)
	}
	if svcs.Config != nil {
		h.registerService(&corev1.ConfigService_ServiceDesc, svcs.Config)
	}
	if svcs.Plugin != nil {
		h.registerService(&corev1.PluginService_ServiceDesc, svcs.Plugin)
	}
	if svcs.Project != nil {
		h.registerService(&corev1.ProjectService_ServiceDesc, svcs.Project)
	}
	if svcs.Usage != nil {
		h.registerService(&corev1.UsageService_ServiceDesc, svcs.Usage)
	}
	if svcs.Browser != nil {
		// Connect HTTP/1.1 仅暴露 BrowserService 的 Unary 状态/控制接口；registerService 自动跳过双向流 AttachBrowserClient。
		h.registerService(&corev1.BrowserService_ServiceDesc, svcs.Browser)
	}
	if svcs.Automation != nil {
		h.registerService(&corev1.AutomationService_ServiceDesc, svcs.Automation)
	}
	if svcs.Artifact != nil {
		h.registerService(&corev1.ArtifactService_ServiceDesc, svcs.Artifact)
	}

	return h
}

// UnaryProcedures 返回当前处理器已注册的全部 Unary RPC 完整路径（按字典序排列）。
func (h *ConnectHTTP1Handler) UnaryProcedures() []string {
	out := make([]string, 0, len(h.unaryRoutes))
	for path := range h.unaryRoutes {
		out = append(out, path)
	}
	sort.Strings(out)
	return out
}

// StreamProcedures 返回当前处理器已注册的全部 Server-Streaming RPC 完整路径（按字典序排列）。
func (h *ConnectHTTP1Handler) StreamProcedures() []string {
	out := make([]string, 0, len(h.streamRoutes))
	for path := range h.streamRoutes {
		out = append(out, path)
	}
	sort.Strings(out)
	return out
}

// ServeHTTP 按 Connect Protocol v1 规则分发单条 HTTP/1.1 POST RPC 请求至对应的 Unary 或 Server-Streaming 路由。
func (h *ConnectHTTP1Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeConnectJSONError(w, http.StatusMethodNotAllowed, "unimplemented", "only POST requests are supported")
		return
	}

	if route, ok := h.unaryRoutes[r.URL.Path]; ok {
		h.serveUnary(w, r, route)
		return
	}
	if route, ok := h.streamRoutes[r.URL.Path]; ok {
		h.serveStream(w, r, route)
		return
	}

	writeConnectJSONError(w, http.StatusNotFound, "unimplemented", fmt.Sprintf("unknown procedure: %s", r.URL.Path))
}

// ==============================
// 私有路由注册、Unary 与 Server-Streaming 适配
// ==============================

const (
	connectContentTypeJSON       = "application/json"
	connectContentTypeStreamJSON = "application/connect+json"
	connectContentTypeNDJSON     = "application/x-ndjson"

	connectEnvelopeHeaderLen = 5    // Connect 帧头固定 5 字节：[flags:1][length:4 big-endian]
	connectFlagData          = 0x00 // 普通未压缩消息帧
	connectFlagCompressed    = 0x01 // 压缩标记位（本桥接层不启用压缩）
	connectFlagEndStream     = 0x02 // 流结束标记位（携带 {} 或 {"error":...}）

	defaultConnectReadBodyTimeout    = 30 * time.Second // 单次请求体读取默认超时，读完后立即解除
	minArtifactUploadReadBodyTimeout = 60 * time.Second // 分片上传 UploadArtifactBlobChunk 在弱网中继下的最小请求体读超时（design/0071）
	artifactUploadChunkProcedure     = "/verdor.core.v1.ArtifactService/UploadArtifactBlobChunk"
	maxConnectEnvelopeInitBuf        = 64 * 1024 // Envelope 载荷初始预分配上限，防止声明超大长度触发盲分配
)

var (
	connectProtoMarshalOpts = protojson.MarshalOptions{
		UseProtoNames:   false, // 与 VerdorDesktop/src/renderer/platform/web/ 100% 对齐 Proto3 标准 lowerCamelCase
		EmitUnpopulated: false, // 通过字段存在性表达 oneof，省略零值并由前端归一化层补齐
		Multiline:       false, // 确保单行紧凑输出，兼容 NDJSON 与 Connect Envelope
	}
	connectProtoUnmarshalOpts = protojson.UnmarshalOptions{
		DiscardUnknown: true, // 容忍客户端前向兼容新增字段
	}
)

type connectUnaryRoute struct {
	impl    any
	handler grpc.MethodHandler
}

type connectStreamRoute struct {
	impl    any
	handler grpc.StreamHandler
}

type connectErrorDetail struct {
	Type  string          `json:"type"`
	Value string          `json:"value"`
	Debug json.RawMessage `json:"debug,omitempty"`
}

type connectErrorBody struct {
	Code    string               `json:"code"`
	Message string               `json:"message"`
	Details []connectErrorDetail `json:"details,omitempty"`
}

type connectEndStreamBody struct {
	Error *connectErrorBody `json:"error,omitempty"`
}

func (h *ConnectHTTP1Handler) registerService(desc *grpc.ServiceDesc, impl any) {
	for _, m := range desc.Methods {
		fullPath := "/" + desc.ServiceName + "/" + m.MethodName
		h.unaryRoutes[fullPath] = connectUnaryRoute{
			impl:    impl,
			handler: m.Handler,
		}
	}
	for _, sd := range desc.Streams {
		if !sd.ServerStreams || sd.ClientStreams {
			continue
		}
		fullPath := "/" + desc.ServiceName + "/" + sd.StreamName
		h.streamRoutes[fullPath] = connectStreamRoute{
			impl:    impl,
			handler: sd.Handler,
		}
	}
}

func (h *ConnectHTTP1Handler) serveUnary(w http.ResponseWriter, r *http.Request, route connectUnaryRoute) {
	mediaType, ok := parseConnectMediaType(r.Header.Get("Content-Type"))
	if !ok || (mediaType != "" && mediaType != connectContentTypeJSON) {
		writeConnectJSONError(w, http.StatusUnsupportedMediaType, "unimplemented", "unsupported content-type; expected application/json")
		return
	}

	readTimeout := h.readBodyTimeout
	if r.URL.Path == artifactUploadChunkProcedure && readTimeout < minArtifactUploadReadBodyTimeout {
		readTimeout = minArtifactUploadReadBodyTimeout
	}
	rc := http.NewResponseController(w)
	_ = rc.SetReadDeadline(time.Now().Add(readTimeout))
	rawBody, err := readBoundedBody(r.Body, h.maxRecvMsgBytes)
	if err != nil {
		// 请求体读取失败（含读超时或超限）时关闭连接并立即冲刷错误响应，
		// 避免 net/http 在 Handler 返回后继续阻塞排空未读完的慢速请求体。
		w.Header().Set("Connection", "close")
		writeMappedGRPCError(w, err)
		_ = rc.Flush()
		return
	}
	_ = rc.SetReadDeadline(time.Time{})

	ctx := h.withRequestContext(r)
	dec := func(v any) error {
		return unmarshalProtoJSON(rawBody, v)
	}

	resp, callErr := route.handler(route.impl, ctx, dec, nil)
	if callErr != nil {
		callErr = rpcerr.EnrichStatus(ctx, callErr)
		writeMappedGRPCError(w, callErr)
		return
	}

	respMsg, ok := resp.(proto.Message)
	if !ok {
		writeConnectJSONError(w, http.StatusInternalServerError, "internal", "service returned non-protobuf response")
		return
	}
	encoded, err := connectProtoMarshalOpts.Marshal(respMsg)
	if err != nil {
		writeConnectJSONError(w, http.StatusInternalServerError, "internal", fmt.Sprintf("marshal response json: %v", err))
		return
	}

	w.Header().Set("Content-Type", connectContentTypeJSON+"; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(encoded)
}

func (h *ConnectHTTP1Handler) serveStream(w http.ResponseWriter, r *http.Request, route connectStreamRoute) {
	mediaType, ok := parseConnectMediaType(r.Header.Get("Content-Type"))
	if !ok {
		writeConnectJSONError(w, http.StatusUnsupportedMediaType, "unimplemented", "invalid content-type header")
		return
	}

	var enveloped bool
	switch mediaType {
	case connectContentTypeStreamJSON:
		enveloped = true
	case "", connectContentTypeJSON:
		enveloped = false
	default:
		writeConnectJSONError(w, http.StatusUnsupportedMediaType, "unimplemented", "unsupported content-type; expected application/connect+json or application/json")
		return
	}

	var (
		reqPayload []byte
		readErr    error
	)
	readTimeout := h.readBodyTimeout
	if r.URL.Path == artifactUploadChunkProcedure && readTimeout < minArtifactUploadReadBodyTimeout {
		readTimeout = minArtifactUploadReadBodyTimeout
	}
	rc := http.NewResponseController(w)
	_ = rc.SetReadDeadline(time.Now().Add(readTimeout))
	if enveloped {
		reqPayload, readErr = readConnectEnvelopeRequest(r.Body, h.maxRecvMsgBytes)
	} else {
		reqPayload, readErr = readBoundedBody(r.Body, h.maxRecvMsgBytes)
	}

	// 读取请求后确保触发 EOF，令 Go net/http 立即启动后台连接读探测，
	// 以便客户端关闭或发送 yamux RST 时毫秒级触发 r.Context().Done()。
	if readErr == nil && enveloped {
		readErr = expectBodyEOF(r.Body)
	}

	flusher, _ := w.(http.Flusher)
	if readErr != nil {
		// 请求体读取失败（含读超时或超限）时关闭连接并立即冲刷错误帧，
		// 避免 net/http 排空未读完的慢速请求体导致响应阻塞。
		w.Header().Set("Connection", "close")
		if enveloped {
			writeEnvelopedStreamHeaders(w)
			_ = writeConnectEndStreamFrame(w, flusher, readErr)
		} else {
			writeMappedGRPCError(w, readErr)
		}
		_ = rc.Flush()
		return
	}
	_ = rc.SetReadDeadline(time.Time{})

	ctx := h.withRequestContext(r)
	stream := &connectServerStream{
		ctx:        ctx,
		reqPayload: reqPayload,
		w:          w,
		flusher:    flusher,
		enveloped:  enveloped,
	}

	callErr := route.handler(route.impl, stream)
	if callErr != nil {
		callErr = rpcerr.EnrichStatus(ctx, callErr)
	}
	stream.finish(callErr)
}

func (h *ConnectHTTP1Handler) withRequestContext(r *http.Request) context.Context {
	ctx := WithRequestOrigin(incomingContextFromHTTP(r), h.origin)
	ctx, _ = rpcerr.ResolveContextLocale(ctx, h.settingsLocale)
	return ctx
}

// connectServerStream 实现轻量内存 [grpc.ServerStream] 适配器，
// 将业务服务通过 `SendMsg` 推送的每条 Protobuf 帧实时编码为 Connect Envelope 或 NDJSON 并立即冲刷。
type connectServerStream struct {
	ctx        context.Context
	reqPayload []byte
	w          http.ResponseWriter
	flusher    http.Flusher
	enveloped  bool

	recvMu   sync.Mutex
	recvDone bool

	writeMu       sync.Mutex
	headerWritten bool
	headerMD      metadata.MD
	trailerMD     metadata.MD
}

var _ grpc.ServerStream = (*connectServerStream)(nil)

// SetHeader 实现 [grpc.ServerStream]，在响应头写出前合并待发送的响应元数据。
func (s *connectServerStream) SetHeader(md metadata.MD) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.headerWritten {
		return status.Error(codes.Internal, "headers already sent")
	}
	s.headerMD = metadata.Join(s.headerMD, md)
	return nil
}

// SendHeader 实现 [grpc.ServerStream]，合并元数据并立即写出并冲刷 HTTP 流响应头。
func (s *connectServerStream) SendHeader(md metadata.MD) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.headerWritten {
		return nil
	}
	s.headerMD = metadata.Join(s.headerMD, md)
	s.writeHeadersLocked()
	if s.flusher != nil {
		s.flusher.Flush()
	}
	return nil
}

// SetTrailer 实现 [grpc.ServerStream]，记录流结束阶段的尾随元数据。
func (s *connectServerStream) SetTrailer(md metadata.MD) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.trailerMD = metadata.Join(s.trailerMD, md)
}

// Context 实现 [grpc.ServerStream]，返回注入了传输来源与语言缓存的请求上下文。
func (s *connectServerStream) Context() context.Context {
	return s.ctx
}

// RecvMsg 实现 [grpc.ServerStream]，将单次 Server-Streaming 请求载荷解码为目标 Protobuf 消息，二次调用返回 [io.EOF]。
func (s *connectServerStream) RecvMsg(m any) error {
	s.recvMu.Lock()
	if s.recvDone {
		s.recvMu.Unlock()
		return io.EOF
	}
	s.recvDone = true
	payload := s.reqPayload
	s.reqPayload = nil
	s.recvMu.Unlock()

	return unmarshalProtoJSON(payload, m)
}

// SendMsg 实现 [grpc.ServerStream]，将下行 Protobuf 帧编码为 Connect Envelope 或 NDJSON 行并实时冲刷至对端。
func (s *connectServerStream) SendMsg(m any) error {
	if err := s.ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}

	msg, ok := m.(proto.Message)
	if !ok {
		return status.Error(codes.Internal, "stream frame is not a protobuf message")
	}
	encoded, err := connectProtoMarshalOpts.Marshal(msg)
	if err != nil {
		return status.Errorf(codes.Internal, "marshal stream frame json: %v", err)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if err := s.ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}

	if !s.headerWritten {
		s.writeHeadersLocked()
	}

	if s.enveloped {
		if err := writeConnectEnvelopeFrame(s.w, connectFlagData, encoded); err != nil {
			return err
		}
	} else {
		if _, err := s.w.Write(encoded); err != nil {
			return err
		}
		if _, err := s.w.Write([]byte{'\n'}); err != nil {
			return err
		}
	}
	if s.flusher != nil {
		s.flusher.Flush()
	}
	return nil
}

func (s *connectServerStream) finish(callErr error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if s.enveloped {
		if !s.headerWritten {
			s.writeHeadersLocked()
		}
		_ = writeConnectEndStreamFrame(s.w, s.flusher, callErr)
		return
	}

	// NDJSON 兼容模式：若在发送首帧前即返回业务错误，直接按标准 Connect HTTP 错误状态码返回。
	if callErr != nil && !s.headerWritten {
		writeMappedGRPCError(s.w, callErr)
		return
	}
	if !s.headerWritten {
		s.writeHeadersLocked()
	}
	if s.flusher != nil {
		s.flusher.Flush()
	}
}

func (s *connectServerStream) writeHeadersLocked() {
	if s.headerWritten {
		return
	}
	s.headerWritten = true
	if s.enveloped {
		writeEnvelopedStreamHeaders(s.w)
		return
	}
	s.w.Header().Set("Content-Type", connectContentTypeNDJSON+"; charset=utf-8")
	s.w.Header().Set("Cache-Control", "no-cache")
	s.w.WriteHeader(http.StatusOK)
}

// ==============================
// 私有编解码、Envelope 帧与错误映射辅助
// ==============================

func writeEnvelopedStreamHeaders(w http.ResponseWriter) {
	w.Header().Set("Content-Type", connectContentTypeStreamJSON)
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
}

func parseConnectMediaType(raw string) (string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", true
	}
	mediaType, _, err := mime.ParseMediaType(trimmed)
	if err != nil {
		return "", false
	}
	return strings.ToLower(mediaType), true
}

func incomingContextFromHTTP(r *http.Request) context.Context {
	if len(r.Header) == 0 {
		return r.Context()
	}
	md := make(metadata.MD, len(r.Header))
	for k, vals := range r.Header {
		lk := strings.ToLower(k)
		if lk == "" || len(vals) == 0 {
			continue
		}
		cp := make([]string, len(vals))
		copy(cp, vals)
		md[lk] = cp
	}
	return metadata.NewIncomingContext(r.Context(), md)
}

func isReadTimeoutError(err error) bool {
	if errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func readBoundedBody(body io.Reader, limit int64) ([]byte, error) {
	if body == nil {
		return nil, nil
	}
	data, exceeded, err := utility.ReadLimited(body, limit)
	if err != nil {
		if isReadTimeoutError(err) {
			return nil, status.Errorf(codes.DeadlineExceeded, "read request body timeout: %v", err)
		}
		return nil, status.Errorf(codes.InvalidArgument, "read request body: %v", err)
	}
	if exceeded {
		return nil, status.Errorf(codes.ResourceExhausted, "request payload exceeds limit of %d bytes", limit)
	}
	return data, nil
}

func readConnectEnvelopeRequest(body io.Reader, limit int64) ([]byte, error) {
	if body == nil {
		return nil, status.Error(codes.InvalidArgument, "missing connect stream envelope")
	}
	var hdr [connectEnvelopeHeaderLen]byte
	if _, err := io.ReadFull(body, hdr[:]); err != nil {
		if isReadTimeoutError(err) {
			return nil, status.Errorf(codes.DeadlineExceeded, "read connect envelope header timeout: %v", err)
		}
		return nil, status.Errorf(codes.InvalidArgument, "read connect envelope header: %v", err)
	}
	flags := hdr[0]
	if flags&connectFlagCompressed != 0 {
		return nil, status.Error(codes.Unimplemented, "compressed connect envelopes are not supported")
	}
	if flags != connectFlagData {
		return nil, status.Errorf(codes.InvalidArgument, "unexpected connect request envelope flags: 0x%02x", flags)
	}
	payloadLen := int64(binary.BigEndian.Uint32(hdr[1:5]))
	if payloadLen > limit {
		return nil, status.Errorf(codes.ResourceExhausted, "connect envelope payload %d exceeds limit %d", payloadLen, limit)
	}
	if payloadLen == 0 {
		return nil, nil
	}
	// 先校验长度上限再按小初始容量渐进读取，避免仅凭大长度声明触发一次性盲分配内存。
	initCap := payloadLen
	if initCap > maxConnectEnvelopeInitBuf {
		initCap = maxConnectEnvelopeInitBuf
	}
	var buf bytes.Buffer
	buf.Grow(int(initCap))
	if _, err := io.CopyN(&buf, body, payloadLen); err != nil {
		if isReadTimeoutError(err) {
			return nil, status.Errorf(codes.DeadlineExceeded, "read connect envelope payload timeout: %v", err)
		}
		return nil, status.Errorf(codes.InvalidArgument, "read connect envelope payload: %v", err)
	}
	return buf.Bytes(), nil
}

func expectBodyEOF(body io.Reader) error {
	if body == nil {
		return nil
	}
	var probe [1]byte
	n, err := body.Read(probe[:])
	if n > 0 {
		return status.Error(codes.InvalidArgument, "server-streaming request accepts only one envelope frame")
	}
	if err != nil && !errors.Is(err, io.EOF) {
		if isReadTimeoutError(err) {
			return status.Errorf(codes.DeadlineExceeded, "finalize stream request body timeout: %v", err)
		}
		return status.Errorf(codes.InvalidArgument, "finalize stream request body: %v", err)
	}
	return nil
}

func unmarshalProtoJSON(raw []byte, v any) error {
	msg, ok := v.(proto.Message)
	if !ok {
		return status.Error(codes.Internal, "request target is not a protobuf message")
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil
	}
	if err := connectProtoUnmarshalOpts.Unmarshal(trimmed, msg); err != nil {
		return status.Errorf(codes.InvalidArgument, "decode request json: %v", err)
	}
	return nil
}

func writeConnectEnvelopeFrame(w io.Writer, flags byte, payload []byte) error {
	var hdr [connectEnvelopeHeaderLen]byte
	hdr[0] = flags
	binary.BigEndian.PutUint32(hdr[1:5], uint32(len(payload)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	if len(payload) > 0 {
		if _, err := w.Write(payload); err != nil {
			return err
		}
	}
	return nil
}

func writeConnectEndStreamFrame(w io.Writer, flusher http.Flusher, callErr error) error {
	var body connectEndStreamBody
	if callErr != nil {
		_, errBody := mapGRPCErrorToConnect(callErr)
		body.Error = &errBody
	}
	payload, err := json.Marshal(body)
	if err != nil {
		payload = []byte(`{"error":{"code":"internal","message":"encode end-stream frame failed"}}`)
	}
	if err := writeConnectEnvelopeFrame(w, connectFlagEndStream, payload); err != nil {
		return err
	}
	if flusher != nil {
		flusher.Flush()
	}
	return nil
}

func writeMappedGRPCError(w http.ResponseWriter, err error) {
	httpStatus, errBody := mapGRPCErrorToConnect(err)
	writeConnectJSONErrorBody(w, httpStatus, errBody)
}

func writeConnectJSONError(w http.ResponseWriter, httpStatus int, codeStr, msg string) {
	writeConnectJSONErrorBody(w, httpStatus, connectErrorBody{
		Code:    codeStr,
		Message: msg,
	})
}

func writeConnectJSONErrorBody(w http.ResponseWriter, httpStatus int, body connectErrorBody) {
	payload, err := json.Marshal(body)
	if err != nil {
		payload = []byte(`{"code":"internal","message":"encode error failed"}`)
	}
	w.Header().Set("Content-Type", connectContentTypeJSON+"; charset=utf-8")
	w.WriteHeader(httpStatus)
	_, _ = w.Write(payload)
}

// mapGRPCErrorToConnect 按 Connect Protocol v1 规范将 gRPC 状态码、details 与上下文错误映射为 HTTP 状态码与 Connect 错误体。
func mapGRPCErrorToConnect(err error) (httpStatus int, body connectErrorBody) {
	if err == nil {
		return http.StatusOK, connectErrorBody{}
	}
	if st, ok := status.FromError(err); ok {
		httpStatus, connectCode := grpcCodeToConnect(st.Code())
		return httpStatus, connectErrorBody{
			Code:    connectCode,
			Message: st.Message(),
			Details: encodeConnectErrorDetails(st),
		}
	}
	switch {
	case errors.Is(err, context.Canceled):
		return http.StatusRequestTimeout, connectErrorBody{Code: "canceled", Message: err.Error()}
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusRequestTimeout, connectErrorBody{Code: "deadline_exceeded", Message: err.Error()}
	default:
		return http.StatusInternalServerError, connectErrorBody{Code: "unknown", Message: err.Error()}
	}
}

// encodeConnectErrorDetails 按 Connect Protocol v1 规范将 google.rpc.Status.details 编码为 JSON details[]：
// type 剥离 type.googleapis.com/ 前缀，value 采用无填充 base64.RawStdEncoding，debug 采用 protojson 对象。
func encodeConnectErrorDetails(st *status.Status) []connectErrorDetail {
	if st == nil {
		return nil
	}
	rawDetails := st.Proto().GetDetails()
	if len(rawDetails) == 0 {
		return nil
	}
	out := make([]connectErrorDetail, 0, len(rawDetails))
	for _, anyMsg := range rawDetails {
		if anyMsg == nil {
			continue
		}
		typeName := strings.TrimPrefix(anyMsg.GetTypeUrl(), "type.googleapis.com/")
		if slash := strings.LastIndex(typeName, "/"); slash >= 0 {
			typeName = typeName[slash+1:]
		}
		if typeName == "" {
			continue
		}
		item := connectErrorDetail{
			Type:  typeName,
			Value: base64.RawStdEncoding.EncodeToString(anyMsg.GetValue()),
		}
		if decoded, err := anyMsg.UnmarshalNew(); err == nil && decoded != nil {
			if rawDebug, mErr := connectProtoMarshalOpts.Marshal(decoded); mErr == nil && len(rawDebug) > 0 {
				item.Debug = json.RawMessage(rawDebug)
			}
		}
		out = append(out, item)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func grpcCodeToConnect(code codes.Code) (int, string) {
	switch code {
	case codes.Canceled:
		return http.StatusRequestTimeout, "canceled"
	case codes.Unknown:
		return http.StatusInternalServerError, "unknown"
	case codes.InvalidArgument:
		return http.StatusBadRequest, "invalid_argument"
	case codes.DeadlineExceeded:
		return http.StatusRequestTimeout, "deadline_exceeded"
	case codes.NotFound:
		return http.StatusNotFound, "not_found"
	case codes.AlreadyExists:
		return http.StatusConflict, "already_exists"
	case codes.PermissionDenied:
		return http.StatusForbidden, "permission_denied"
	case codes.ResourceExhausted:
		return http.StatusTooManyRequests, "resource_exhausted"
	case codes.FailedPrecondition:
		return http.StatusPreconditionFailed, "failed_precondition"
	case codes.Aborted:
		return http.StatusConflict, "aborted"
	case codes.OutOfRange:
		return http.StatusBadRequest, "out_of_range"
	case codes.Unimplemented:
		return http.StatusNotFound, "unimplemented"
	case codes.Internal:
		return http.StatusInternalServerError, "internal"
	case codes.Unavailable:
		return http.StatusServiceUnavailable, "unavailable"
	case codes.DataLoss:
		return http.StatusInternalServerError, "data_loss"
	case codes.Unauthenticated:
		return http.StatusUnauthorized, "unauthenticated"
	default:
		return http.StatusInternalServerError, "unknown"
	}
}
