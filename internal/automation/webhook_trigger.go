package automation

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/google/uuid"
)

// ==============================
// 导出常量、配置选项与签名辅助函数
// ==============================

// 通用 HMAC-SHA256 Webhook 端点路径前缀与标准请求头名称（design/0065 / plan/0068）。
const (
	WebhookEndpointPrefix       = "/webhooks/v1/automations/"
	WebhookHeaderTimestamp      = "X-Verdor-Timestamp"
	WebhookHeaderDeliveryID     = "X-Verdor-Delivery-Id"
	WebhookHeaderSignature256   = "X-Verdor-Signature-256"
	WebhookSignaturePrefix      = "sha256="
	DefaultWebhookRatePerMinute = 30.0
	DefaultWebhookRateBurst     = 10
	DefaultWebhookEventTTL      = time.Hour
)

// WebhookHandlerOptions 构造独立通用 Webhook 接收处理器 [WebhookHandler] 的依赖与策略覆盖项。
type WebhookHandlerOptions struct {
	Repo               contracts.AutomationRepository // 必填：持久化自动化计划与事件收件箱仓储
	Secrets            *SecretStore                   // 独立 0600 密钥存储器（为空时 Fail-Closed 拒绝全部请求）
	ConfigReader       ConfigReader                   // 可选：动态读取节点级自动化配置（启用时强制校验 webhook_enabled）
	Wakeup             *Wakeup                        // 可选：新事件落箱成功后即时唤醒调度 Worker
	NowFn              func() time.Time               // 可选：时间源（默认 UTC 当前时间，供测试注入）
	MaxBodyBytes       int64                          // 可选：请求体硬上限（默认 64 KiB）
	ReplaySkew         time.Duration                  // 可选：防重放时间戳允许偏移（默认 ±300s）
	MaxPending         int                            // 可选：单计划未消费积压上限（默认 64）
	RateLimitPerMinute float64                        // 可选：单计划每分钟允许速率（默认 30）
	RateLimitBurst     int                            // 可选：单计划突发令牌桶容量（默认 10）
	EventTTL           time.Duration                  // 可选：收件箱事件有效期（默认 1 小时）
}

// ComputeWebhookSignature 计算通用 Webhook 标准签名值 `sha256=<64hex>`，
// 签名明文严格按 `<timestamp>.<rawBody>` 拼接（HMAC-SHA256）。
func ComputeWebhookSignature(secret, timestamp string, rawBody []byte) string {
	return WebhookSignaturePrefix + hex.EncodeToString(computeWebhookHMACBytes(secret, timestamp, rawBody))
}

// ==============================
// WebhookHandler 独立通用接收处理器
// ==============================

// WebhookHandler 实现严格隔离于 `verdor.core.v1` 控制面的单一通用 HMAC-SHA256 Webhook HTTP 处理器。
// 仅暴露 `POST /webhooks/v1/automations/{schedule_id}`，按顺序执行路由校验、总控 Fail-Closed 守卫、
// 内容类型与 64 KiB 体积限制、必填头与防重放校验、单计划内存令牌桶限流、常量时间 HMAC-SHA256 验签、
// 白名单纯文本脱敏摘要提取、积压上限保护及「先落库再 202 ACK」语义。
type WebhookHandler struct {
	repo         contracts.AutomationRepository
	secrets      *SecretStore
	configFn     ConfigReader
	wakeup       *Wakeup
	nowFn        func() time.Time
	maxBodyBytes int64
	replaySkew   time.Duration
	maxPending   int
	eventTTL     time.Duration
	limiter      *webhookRateLimiter
}

var _ http.Handler = (*WebhookHandler)(nil)

// NewWebhookHandler 构造通用 Webhook HTTP 接收处理器；Repo 为空时返回 [contracts.ErrInvalidArgument]。
func NewWebhookHandler(opts WebhookHandlerOptions) (*WebhookHandler, error) {
	if opts.Repo == nil {
		return nil, fmt.Errorf("%w: automation repository is required", contracts.ErrInvalidArgument)
	}
	secrets := opts.Secrets
	if secrets == nil {
		secrets = NewSecretStore("")
	}
	nowFn := opts.NowFn
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	maxBody := opts.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = contracts.DefaultAutomationWebhookMaxBodySize
	}
	replaySkew := opts.ReplaySkew
	if replaySkew <= 0 {
		replaySkew = contracts.DefaultAutomationWebhookReplaySkew
	}
	maxPending := opts.MaxPending
	if maxPending <= 0 {
		maxPending = contracts.DefaultAutomationWebhookMaxPending
	}
	ratePerMin := opts.RateLimitPerMinute
	if ratePerMin <= 0 {
		ratePerMin = DefaultWebhookRatePerMinute
	}
	burst := opts.RateLimitBurst
	if burst <= 0 {
		burst = DefaultWebhookRateBurst
	}
	eventTTL := opts.EventTTL
	if eventTTL <= 0 {
		eventTTL = DefaultWebhookEventTTL
	}

	return &WebhookHandler{
		repo:         opts.Repo,
		secrets:      secrets,
		configFn:     opts.ConfigReader,
		wakeup:       opts.Wakeup,
		nowFn:        nowFn,
		maxBodyBytes: maxBody,
		replaySkew:   replaySkew,
		maxPending:   maxPending,
		eventTTL:     eventTTL,
		limiter:      newWebhookRateLimiter(ratePerMin/60.0, burst),
	}, nil
}

// ServeHTTP 处理单次入站 Webhook 请求，所有错误响应均不泄露密钥明文或内部栈信息。
func (h *WebhookHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")

	// 1. 严格路由匹配：仅接受 /webhooks/v1/automations/{schedule_id}。
	scheduleID, ok := extractWebhookScheduleID(r.URL.Path)
	if !ok {
		writeWebhookError(w, http.StatusNotFound, "not_found")
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeWebhookError(w, http.StatusMethodNotAllowed, "method_not_allowed")
		return
	}

	// 2. 节点级总控 Fail-Closed 守卫：配置未显式开启 webhook_enabled 时立即拒绝。
	if h.configFn != nil {
		_, webhookEnabled, _, _ := contracts.ResolveAutomationConfig(h.configFn())
		if !webhookEnabled {
			writeWebhookError(w, http.StatusServiceUnavailable, "webhook_disabled")
			return
		}
	}

	// 3. 媒体类型校验：仅允许 application/json。
	mediaType, _, mediaErr := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if mediaErr != nil || !strings.EqualFold(mediaType, "application/json") {
		writeWebhookError(w, http.StatusUnsupportedMediaType, "unsupported_media_type")
		return
	}

	// 4. 请求体硬体积上限（默认 64 KiB）。
	body := r.Body
	if body == nil {
		body = http.NoBody
	}
	limitedBody := http.MaxBytesReader(w, body, h.maxBodyBytes)
	defer func() { _ = limitedBody.Close() }()
	rawBody, readErr := io.ReadAll(limitedBody)
	if readErr != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(readErr, &maxBytesErr) {
			writeWebhookError(w, http.StatusRequestEntityTooLarge, "payload_too_large")
			return
		}
		writeWebhookError(w, http.StatusBadRequest, "invalid_request_body")
		return
	}

	// 5. 必填投递号、防重放时间戳与签名头格式校验。
	deliveryID := r.Header.Get(WebhookHeaderDeliveryID)
	if !isValidDeliveryID(deliveryID) {
		writeWebhookError(w, http.StatusBadRequest, "invalid_delivery_id")
		return
	}

	now := h.nowFn().UTC()
	tsHeader := strings.TrimSpace(r.Header.Get(WebhookHeaderTimestamp))
	if !isTimestampWithinSkew(tsHeader, now, h.replaySkew) {
		writeWebhookError(w, http.StatusUnauthorized, "unauthorized")
		return
	}

	providedMAC, sigOK := parseWebhookSignatureHeader(r.Header.Get(WebhookHeaderSignature256))
	if !sigOK {
		writeWebhookError(w, http.StatusUnauthorized, "unauthorized")
		return
	}

	// 6. 单计划内存令牌桶限流（在访问数据库前拦截突发洪峰）。
	if allowed, retryAfterSec := h.limiter.allow(scheduleID, now); !allowed {
		w.Header().Set("Retry-After", strconv.Itoa(retryAfterSec))
		writeWebhookError(w, http.StatusTooManyRequests, "rate_limit_exceeded")
		return
	}

	// 7. 核验目标计划状态并执行常量时间 HMAC-SHA256 验签。
	ctx := r.Context()
	sched, err := h.repo.GetAutomationSchedule(ctx, scheduleID, false)
	if err != nil {
		if errors.Is(err, contracts.ErrNotFound) || errors.Is(err, contracts.ErrInvalidArgument) {
			writeWebhookError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		slog.Warn("webhook schedule lookup failed", "schedule_id", scheduleID, "error", err)
		writeWebhookError(w, http.StatusServiceUnavailable, "storage_unavailable")
		return
	}
	if sched == nil || sched.DeletedUnixMs > 0 || !sched.Enabled || sched.TriggerKind != contracts.AutomationTriggerWebhook {
		writeWebhookError(w, http.StatusUnauthorized, "unauthorized")
		return
	}

	secret, found, secErr := h.secrets.Get(scheduleID)
	if secErr != nil {
		slog.Warn("webhook secret lookup failed", "schedule_id", scheduleID, "error", secErr)
		writeWebhookError(w, http.StatusServiceUnavailable, "secret_store_unavailable")
		return
	}
	if !found || secret == "" {
		writeWebhookError(w, http.StatusUnauthorized, "unauthorized")
		return
	}

	expectedMAC := computeWebhookHMACBytes(secret, tsHeader, rawBody)
	if !hmac.Equal(providedMAC, expectedMAC) {
		writeWebhookError(w, http.StatusUnauthorized, "unauthorized")
		return
	}

	// 8. 验签通过后解析 JSON 对象并提取白名单标量纯文本摘要（绝不覆盖任务指令/模型/项目/权限）。
	summary, parseErr := extractSanitizedWebhookSummary(rawBody)
	if parseErr != nil {
		writeWebhookError(w, http.StatusBadRequest, "invalid_json_payload")
		return
	}

	// 9. 检查单计划未消费积压上限。
	pendingCount, countErr := h.repo.CountPendingAutomationEvents(ctx, scheduleID)
	if countErr != nil {
		slog.Warn("webhook pending event count failed", "schedule_id", scheduleID, "error", countErr)
		writeWebhookError(w, http.StatusServiceUnavailable, "storage_unavailable")
		return
	}
	if pendingCount >= h.maxPending {
		w.Header().Set("Retry-After", "5")
		writeWebhookError(w, http.StatusTooManyRequests, "pending_backlog_full")
		return
	}

	// 10. 先持久落库，再返回 202 Accepted；存储失败严格返回 503，绝不虚报接收成功。
	evt := contracts.AutomationEvent{
		EventID:        "aevt_" + uuid.NewString(),
		ScheduleID:     scheduleID,
		Revision:       sched.Revision,
		Source:         contracts.AutomationTriggerWebhook,
		TriggerKey:     "webhook:" + scheduleID + ":" + deliveryID,
		PayloadSummary: summary,
		State:          contracts.AutomationEventStatePending,
		ReceivedUnixMs: now.UnixMilli(),
		ExpiresUnixMs:  now.Add(h.eventTTL).UnixMilli(),
	}
	_, created, enqErr := h.repo.EnqueueAutomationEvent(ctx, evt)
	if enqErr != nil {
		slog.Warn("webhook event enqueue failed", "schedule_id", scheduleID, "delivery_id", deliveryID, "error", enqErr)
		writeWebhookError(w, http.StatusServiceUnavailable, "storage_unavailable")
		return
	}
	if created && h.wakeup != nil {
		h.wakeup.Trigger()
	}

	writeWebhookJSON(w, http.StatusAccepted, webhookAcceptedResponse{
		Accepted:     true,
		Deduplicated: !created,
		DeliveryID:   deliveryID,
	})
}

// ==============================
// 私有校验、白名单脱敏与令牌桶限流
// ==============================

const (
	maxWebhookScheduleIDLen   = 128
	maxWebhookDeliveryIDLen   = 128
	maxWebhookSummaryFields   = 8
	maxWebhookSummaryRunes    = 512
	maxWebhookTrackedBuckets  = 1024
	webhookBucketIdleEvictTTL = 5 * time.Minute
)

// webhookSummaryWhitelistKeys 按确定性顺序定义允许提取进不可信参考摘要的标量键白名单。
// 明确排除 instruction / instruction_text / project_id / session_id / model_id / permissions 等控制字段。
var webhookSummaryWhitelistKeys = []string{
	"event",
	"action",
	"ref",
	"branch",
	"repository",
	"repo",
	"actor",
	"sender",
	"summary",
	"title",
	"status",
	"url",
}

type webhookAcceptedResponse struct {
	Accepted     bool   `json:"accepted"`
	Deduplicated bool   `json:"deduplicated"`
	DeliveryID   string `json:"delivery_id"`
}

type webhookErrorResponse struct {
	Error string `json:"error"`
}

func computeWebhookHMACBytes(secret, timestamp string, rawBody []byte) []byte {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(timestamp))
	_, _ = mac.Write([]byte{'.'})
	_, _ = mac.Write(rawBody)
	return mac.Sum(nil)
}

func extractWebhookScheduleID(path string) (string, bool) {
	if !strings.HasPrefix(path, WebhookEndpointPrefix) {
		return "", false
	}
	id := strings.TrimPrefix(path, WebhookEndpointPrefix)
	if id == "" || len(id) > maxWebhookScheduleIDLen || id == "." || id == ".." {
		return "", false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if !isAlphaNum && c != '-' && c != '_' && c != '.' {
			return "", false
		}
	}
	return id, true
}

func isValidDeliveryID(id string) bool {
	if len(id) == 0 || len(id) > maxWebhookDeliveryIDLen {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		// 仅允许安全可打印非空白 ASCII（0x21..0x7e）。
		if c < 0x21 || c > 0x7e {
			return false
		}
	}
	return true
}

func isTimestampWithinSkew(tsHeader string, now time.Time, maxSkew time.Duration) bool {
	if tsHeader == "" {
		return false
	}
	sec, err := strconv.ParseInt(tsHeader, 10, 64)
	if err != nil || sec <= 0 {
		return false
	}
	skew := now.Sub(time.Unix(sec, 0).UTC())
	if skew < 0 {
		skew = -skew
	}
	return skew <= maxSkew
}

func parseWebhookSignatureHeader(header string) ([]byte, bool) {
	trimmed := strings.TrimSpace(header)
	if !strings.HasPrefix(trimmed, WebhookSignaturePrefix) {
		return nil, false
	}
	hexPart := strings.TrimPrefix(trimmed, WebhookSignaturePrefix)
	if len(hexPart) != sha256.Size*2 {
		return nil, false
	}
	decoded, err := hex.DecodeString(hexPart)
	if err != nil || len(decoded) != sha256.Size {
		return nil, false
	}
	return decoded, true
}

func extractSanitizedWebhookSummary(rawBody []byte) (string, error) {
	dec := json.NewDecoder(bytes.NewReader(rawBody))
	dec.UseNumber()

	var obj map[string]any
	if err := dec.Decode(&obj); err != nil {
		return "", err
	}
	if obj == nil {
		return "", errors.New("webhook payload must be a JSON object")
	}
	// 拒绝正文尾部拼接的额外 JSON 值。
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return "", errors.New("unexpected trailing data after JSON object")
	}

	parts := make([]string, 0, maxWebhookSummaryFields)
	for _, key := range webhookSummaryWhitelistKeys {
		if len(parts) >= maxWebhookSummaryFields {
			break
		}
		rawVal, exists := obj[key]
		if !exists || rawVal == nil {
			continue
		}
		formatted, ok := formatWebhookScalar(rawVal)
		if !ok {
			continue
		}
		parts = append(parts, key+"="+formatted)
	}

	summary := strings.Join(parts, "; ")
	return truncateRunes(summary, maxWebhookSummaryRunes), nil
}

func formatWebhookScalar(v any) (string, bool) {
	switch val := v.(type) {
	case string:
		cleaned := sanitizeWebhookString(val)
		if cleaned == "" {
			return "", false
		}
		return cleaned, true
	case json.Number:
		cleaned := sanitizeWebhookString(val.String())
		if cleaned == "" {
			return "", false
		}
		return cleaned, true
	case bool:
		return strconv.FormatBool(val), true
	default:
		// 拒绝嵌套对象、数组及其他非标量值。
		return "", false
	}
}

func sanitizeWebhookString(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	lastSpace := false
	for _, r := range s {
		if r == '\r' || r == '\n' || r == '\t' {
			if !lastSpace && b.Len() > 0 {
				b.WriteByte(' ')
				lastSpace = true
			}
			continue
		}
		if unicode.IsControl(r) {
			continue
		}
		if unicode.IsSpace(r) {
			if !lastSpace && b.Len() > 0 {
				b.WriteByte(' ')
				lastSpace = true
			}
			continue
		}
		b.WriteRune(r)
		lastSpace = false
	}
	return strings.TrimSpace(b.String())
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	if maxRunes <= 3 {
		return string(runes[:maxRunes])
	}
	return string(runes[:maxRunes-3]) + "..."
}

func writeWebhookError(w http.ResponseWriter, statusCode int, code string) {
	writeWebhookJSON(w, statusCode, webhookErrorResponse{Error: code})
}

func writeWebhookJSON(w http.ResponseWriter, statusCode int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(payload)
}

type webhookTokenBucket struct {
	tokens     float64
	lastRefill time.Time
}

type webhookRateLimiter struct {
	mu         sync.Mutex
	ratePerSec float64
	burst      float64
	buckets    map[string]*webhookTokenBucket
}

func newWebhookRateLimiter(ratePerSec float64, burst int) *webhookRateLimiter {
	if ratePerSec <= 0 {
		ratePerSec = DefaultWebhookRatePerMinute / 60.0
	}
	if burst <= 0 {
		burst = DefaultWebhookRateBurst
	}
	return &webhookRateLimiter{
		ratePerSec: ratePerSec,
		burst:      float64(burst),
		buckets:    make(map[string]*webhookTokenBucket),
	}
}

func (l *webhookRateLimiter) allow(key string, now time.Time) (bool, int) {
	l.mu.Lock()
	defer l.mu.Unlock()

	bucket, exists := l.buckets[key]
	if !exists {
		if len(l.buckets) >= maxWebhookTrackedBuckets {
			l.evictIdleLocked(now)
		}
		bucket = &webhookTokenBucket{
			tokens:     l.burst,
			lastRefill: now,
		}
		l.buckets[key] = bucket
	}

	elapsed := now.Sub(bucket.lastRefill).Seconds()
	if elapsed > 0 {
		bucket.tokens += elapsed * l.ratePerSec
		if bucket.tokens > l.burst {
			bucket.tokens = l.burst
		}
		bucket.lastRefill = now
	}

	if bucket.tokens >= 1.0 {
		bucket.tokens -= 1.0
		return true, 0
	}

	needed := 1.0 - bucket.tokens
	waitSec := int(math.Ceil(needed / l.ratePerSec))
	if waitSec < 1 {
		waitSec = 1
	}
	return false, waitSec
}

func (l *webhookRateLimiter) evictIdleLocked(now time.Time) {
	for k, b := range l.buckets {
		if now.Sub(b.lastRefill) >= webhookBucketIdleEvictTTL {
			delete(l.buckets, k)
		}
	}
	if len(l.buckets) < maxWebhookTrackedBuckets {
		return
	}
	// 若仍超容量则清理最久未活跃条目，防止探测流量导致内存无界增长。
	var (
		oldestKey  string
		oldestTime time.Time
	)
	for k, b := range l.buckets {
		if oldestKey == "" || b.lastRefill.Before(oldestTime) {
			oldestKey = k
			oldestTime = b.lastRefill
		}
	}
	if oldestKey != "" {
		delete(l.buckets, oldestKey)
	}
}
