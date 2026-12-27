package pet

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 导出五态常量、TTL 规则与持久化结构（design/0091 §6.1）
// ==============================

// 插件内部归约的五级工作台活动状态（优先级：waiting > failed > review > running > idle）。
const (
	StateWaiting = "waiting" // 存在待决审批，FIFO 顺序展示（TTL 24h）
	StateFailed  = "failed"  // 最近回合/任务失败（TTL 1h）
	StateReview  = "review"  // 最近任务完成待查阅（TTL 7d）
	StateRunning = "running" // 存在活跃运行中的对话或子会话
	StateIdle    = "idle"    // 全部静息待命

	RhythmSettle = "settle" // 连续播放 3 轮后自动沉降为 ×6 慢速静息
	RhythmLively = "lively" // 保持持续活跃律动

	waitingTTL = 24 * time.Hour     // 待审批队列条目有效期（design/0091 §6.1）
	failedTTL  = 1 * time.Hour      // 失败提醒有效期（design/0091 §6.1）
	reviewTTL  = 7 * 24 * time.Hour // 未读完成提醒有效期（design/0091 §6.1）

	settingKeyPrefs              = "pet_prefs"
	settingKeyCustomAppearances  = "custom_appearances"
	settingPrefixAppearanceChunk = "appearance_chunk:"
	maxCustomAppearances         = 16
	maxCustomSpriteRawBytes      = 384 * 1024 // 小图经 base64 分块存 host.storage@v1；2MB+ 大图走独立源 IndexedDB + 元数据登记
	appearanceChunkChars         = 36 * 1024  // 单键 JSON 严格 <= 48 KiB（低于 64 KiB 单键配额）
)

// PetPreferences 保存于 `verdor-pet` 自身 `host.storage@v1` 隔离空间的外观与动效偏好。
type PetPreferences struct {
	ActiveAppearanceID string  `json:"activeAppearanceId"` // 当前选用的已导入 Codex 宠物 ID（未导入前为空）
	Scale              float64 `json:"scale"`              // 缩放倍率，钳制于 [0.75, 1.5]
	RhythmMode         string  `json:"rhythmMode"`         // "settle" | "lively"
}

// CustomAppearanceMeta 描述用户导入至本插件的 Codex v1/v2 宠物外观元信息。
type CustomAppearanceMeta struct {
	ID            string `json:"id"`
	Name          string `json:"name"`
	Description   string `json:"description,omitempty"`
	SpriteVersion int    `json:"spriteVersion"` // 1 (1536x1872) | 2 (1536x2288)
	ImageFormat   string `json:"imageFormat"`   // "png" | "webp"
	ImageWidth    uint32 `json:"imageWidth"`
	ImageHeight   uint32 `json:"imageHeight"`
	Rows          int    `json:"rows"`
	ChunkCount    int    `json:"chunkCount"`
	StorageMode   string `json:"storageMode,omitempty"` // "indexeddb" | "storage_chunks"
	CreatedUnixMs int64  `json:"createdUnixMs"`
}

// ReducedActivity 汇总多会话归约后的最高优先级状态、脱敏条目与 [pluginv1.PluginWindowSummary]。
type ReducedActivity struct {
	State           string                        `json:"state"`
	Tone            string                        `json:"tone"`
	Title           string                        `json:"title"`
	Subtitle        string                        `json:"subtitle"`
	BadgeCount      uint32                        `json:"badgeCount"`
	TargetSessionID string                        `json:"targetSessionId,omitempty"`
	ActiveItems     []SessionActivitySnapshot     `json:"activeItems,omitempty"`
	WindowSummary   *pluginv1.PluginWindowSummary `json:"-"`
}

// SessionActivitySnapshot 描述单条脱敏的活跃会话状态条目（用于气泡与声明式视图展示）。
type SessionActivitySnapshot struct {
	SessionID string `json:"sessionId"`
	State     string `json:"state"`
	Title     string `json:"title,omitempty"`
	Tone      string `json:"tone"`
}

// ==============================
// 导出 host.events@v1 批量事件归约入口
// ==============================

// OnEvent 实现 [pluginsdk.EventSubscriber]，按 `waiting > failed > review > running > idle`
// 优先级与 TTL 归约 `events:session` / `events:turn` / `events:approval` / `events:subsession` 批量事件，
// 并在归约摘要发生实质变更时刷新 `mascot` 窗口摘要与声明式视图。
func (p *Plugin) OnEvent(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.OnEventRequest) (*pluginv1.OnEventResponse, error) {
	if req == nil || len(req.GetEvents()) == 0 {
		return &pluginv1.OnEventResponse{Ok: true}, nil
	}

	now := p.currentTime()
	loc := resolveLocale(ctx, "")
	var ackCursor uint64

	p.mu.Lock()
	for _, ev := range req.GetEvents() {
		if ev == nil {
			continue
		}
		if ev.GetCursor() > ackCursor {
			ackCursor = ev.GetCursor()
		}
		if ev.GetOriginPluginId() == PluginID {
			continue
		}
		p.applyEventLocked(ev, now)
	}
	p.pruneExpiredLocked(now)
	reduced := p.reduceActivityLocked(loc)
	nextKey := fmt.Sprintf("%s|%s|%d|%s", reduced.State, reduced.TargetSessionID, reduced.BadgeCount, reduced.Tone)
	changed := nextKey != p.lastReducedKey
	if changed {
		p.lastReducedKey = nextKey
	}
	p.mu.Unlock()

	if changed {
		p.dataRev.Add(1)
		if host != nil {
			_, _ = host.Window().Update(ctx, &pluginv1.UpdatePluginWindowRequest{
				WindowKey:   "mascot",
				Summary:     reduced.WindowSummary,
				RefreshView: true,
			})
			_ = host.EmitUiEffect(ctx, &pluginv1.EmitUiEffectRequest{
				ViewId:      "mascot",
				RefreshView: true,
			})
		}
	}

	return &pluginv1.OnEventResponse{
		Ok:        true,
		AckCursor: ackCursor,
	}, nil
}

// CurrentSummary 返回按当前时钟剔除过期 TTL 后的归约活动快照（线程安全）。
func (p *Plugin) CurrentSummary(locale string) ReducedActivity {
	now := p.currentTime()
	p.mu.Lock()
	defer p.mu.Unlock()
	p.pruneExpiredLocked(now)
	return p.reduceActivityLocked(locale)
}

// ==============================
// 私有会话状态机、优先级归约、存储水合与图像头校验
// ==============================

type sessionActivity struct {
	sessionID string
	state     string
	title     string
	enteredAt time.Time
	updatedAt time.Time
	expiresAt time.Time
}

func defaultPetPreferences() PetPreferences {
	return PetPreferences{
		ActiveAppearanceID: "",
		Scale:              1.0,
		RhythmMode:         RhythmSettle,
	}
}

func normalizePrefs(in PetPreferences) PetPreferences {
	out := in
	out.ActiveAppearanceID = strings.TrimSpace(out.ActiveAppearanceID)
	if out.Scale <= 0 || math.IsNaN(out.Scale) || math.IsInf(out.Scale, 0) {
		out.Scale = 1.0
	}
	if out.Scale < 0.75 {
		out.Scale = 0.75
	}
	if out.Scale > 1.5 {
		out.Scale = 1.5
	}
	if out.RhythmMode != RhythmLively {
		out.RhythmMode = RhythmSettle
	}
	return out
}

func statePriority(st string) int {
	switch st {
	case StateWaiting:
		return 4
	case StateFailed:
		return 3
	case StateReview:
		return 2
	case StateRunning:
		return 1
	default:
		return 0
	}
}

func stateTone(st string) string {
	switch st {
	case StateWaiting:
		return "amber"
	case StateFailed:
		return "destructive"
	case StateReview:
		return "done"
	case StateRunning:
		return "primary"
	default:
		return "muted"
	}
}

func (p *Plugin) applyEventLocked(ev *pluginv1.PluginEventEnvelope, now time.Time) {
	domain := strings.ToLower(strings.TrimSpace(ev.GetDomain()))
	evType := strings.ToLower(strings.TrimSpace(ev.GetEventType()))
	sessionID := strings.TrimSpace(ev.GetSessionId())

	var payload map[string]any
	if raw := strings.TrimSpace(ev.GetPayloadJson()); raw != "" {
		_ = json.Unmarshal([]byte(raw), &payload)
	}
	if sessionID == "" {
		sessionID = extractStringField(payload, "session_id", "sessionId")
	}
	if sessionID == "" {
		sessionID = "workspace-default"
	}

	title := extractStringField(payload, "title", "session_title", "sessionTitle", "summary")
	statusHint := strings.ToLower(extractStringField(payload, "status", "state", "phase", "action", "result"))

	setState := func(next string, ttl time.Duration) {
		prev := p.sessions[sessionID]
		entered := now
		if prev != nil && prev.state == next && !prev.enteredAt.IsZero() {
			entered = prev.enteredAt
		}
		if title == "" && prev != nil {
			title = prev.title
		}
		var exp time.Time
		if ttl > 0 {
			exp = now.Add(ttl)
		}
		p.sessions[sessionID] = &sessionActivity{
			sessionID: sessionID,
			state:     next,
			title:     title,
			enteredAt: entered,
			updatedAt: now,
			expiresAt: exp,
		}
	}

	switch domain {
	case "events:approval":
		switch {
		case strings.Contains(evType, "resolved") || statusHint == "resolved" || statusHint == "approved" || statusHint == "denied":
			if cur := p.sessions[sessionID]; cur != nil && cur.state == StateWaiting {
				delete(p.sessions, sessionID)
			}
		default:
			setState(StateWaiting, waitingTTL)
		}
	case "events:turn":
		switch {
		case strings.Contains(evType, "fail") || strings.Contains(evType, "error") || statusHint == "failed" || statusHint == "error":
			setState(StateFailed, failedTTL)
		case strings.Contains(evType, "complete") || strings.Contains(evType, "done") || strings.Contains(evType, "finish") ||
			statusHint == "completed" || statusHint == "done" || statusHint == "review":
			setState(StateReview, reviewTTL)
		case strings.Contains(evType, "cancel") || statusHint == "canceled" || statusHint == "idle":
			delete(p.sessions, sessionID)
		default:
			setState(StateRunning, 0)
		}
	case "events:subsession":
		switch {
		case strings.Contains(evType, "fail") || statusHint == "failed" || statusHint == "error":
			setState(StateFailed, failedTTL)
		case strings.Contains(evType, "complete") || statusHint == "completed" || statusHint == "done":
			setState(StateReview, reviewTTL)
		case strings.Contains(evType, "delete") || strings.Contains(evType, "cancel") || statusHint == "idle":
			delete(p.sessions, sessionID)
		default:
			setState(StateRunning, 0)
		}
	case "events:session":
		switch {
		case strings.Contains(evType, "delete") || strings.Contains(evType, "archive") || strings.Contains(evType, "read") ||
			statusHint == "deleted" || statusHint == "archived" || statusHint == "read" || statusHint == "idle":
			delete(p.sessions, sessionID)
		case statusHint == "waiting" || statusHint == "approval_pending":
			setState(StateWaiting, waitingTTL)
		case statusHint == "failed" || statusHint == "error":
			setState(StateFailed, failedTTL)
		case statusHint == "review" || statusHint == "completed":
			setState(StateReview, reviewTTL)
		case statusHint == "running" || statusHint == "busy" || statusHint == "streaming":
			setState(StateRunning, 0)
		default:
			if cur := p.sessions[sessionID]; cur != nil && title != "" {
				cur.title = title
				cur.updatedAt = now
			}
		}
	}
}

func (p *Plugin) pruneExpiredLocked(now time.Time) {
	for id, item := range p.sessions {
		if item == nil {
			delete(p.sessions, id)
			continue
		}
		if !item.expiresAt.IsZero() && !now.Before(item.expiresAt) {
			delete(p.sessions, id)
		}
	}
}

func (p *Plugin) reduceActivityLocked(locale string) ReducedActivity {
	if len(p.sessions) == 0 {
		title := t(locale, "state.idle_title", nil)
		subtitle := t(locale, "state.idle_subtitle", nil)
		return ReducedActivity{
			State:    StateIdle,
			Tone:     stateTone(StateIdle),
			Title:    title,
			Subtitle: subtitle,
			WindowSummary: &pluginv1.PluginWindowSummary{
				Tone:     stateTone(StateIdle),
				Title:    title,
				Subtitle: subtitle,
			},
		}
	}

	items := make([]*sessionActivity, 0, len(p.sessions))
	for _, s := range p.sessions {
		if s != nil {
			items = append(items, s)
		}
	}
	sort.Slice(items, func(i, j int) bool {
		pi, pj := statePriority(items[i].state), statePriority(items[j].state)
		if pi != pj {
			return pi > pj
		}
		// waiting 严格遵循 FIFO（先进入的待审批排前）；其余态按最新更新时间降序。
		if items[i].state == StateWaiting {
			if !items[i].enteredAt.Equal(items[j].enteredAt) {
				return items[i].enteredAt.Before(items[j].enteredAt)
			}
		} else if !items[i].updatedAt.Equal(items[j].updatedAt) {
			return items[i].updatedAt.After(items[j].updatedAt)
		}
		return items[i].sessionID < items[j].sessionID
	})

	top := items[0]
	var topCount uint32
	activeSnaps := make([]SessionActivitySnapshot, 0, min(len(items), 5))
	for _, it := range items {
		if it.state == top.state {
			topCount++
		}
		if len(activeSnaps) < 5 {
			activeSnaps = append(activeSnaps, SessionActivitySnapshot{
				SessionID: it.sessionID,
				State:     it.state,
				Title:     it.title,
				Tone:      stateTone(it.state),
			})
		}
	}

	countStr := strconv.FormatUint(uint64(topCount), 10)
	var title, subtitle string
	switch top.state {
	case StateWaiting:
		title = t(locale, "state.waiting_title", nil)
		subtitle = t(locale, "state.waiting_subtitle", map[string]string{"count": countStr})
	case StateFailed:
		title = t(locale, "state.failed_title", nil)
		subtitle = t(locale, "state.failed_subtitle", nil)
	case StateReview:
		title = t(locale, "state.review_title", nil)
		subtitle = t(locale, "state.review_subtitle", nil)
	case StateRunning:
		title = t(locale, "state.running_title", nil)
		subtitle = t(locale, "state.running_subtitle", map[string]string{"count": countStr})
	default:
		title = t(locale, "state.idle_title", nil)
		subtitle = t(locale, "state.idle_subtitle", nil)
	}
	if top.title != "" && (top.state == StateFailed || top.state == StateReview || top.state == StateWaiting) {
		subtitle = top.title
	}

	tone := stateTone(top.state)
	return ReducedActivity{
		State:           top.state,
		Tone:            tone,
		Title:           title,
		Subtitle:        subtitle,
		BadgeCount:      topCount,
		TargetSessionID: top.sessionID,
		ActiveItems:     activeSnaps,
		WindowSummary: &pluginv1.PluginWindowSummary{
			Tone:            tone,
			Title:           title,
			Subtitle:        subtitle,
			BadgeCount:      topCount,
			TargetSessionId: top.sessionID,
		},
	}
}

func (p *Plugin) ensureStorageHydrated(ctx context.Context, host *pluginsdk.HostClient) {
	if host == nil {
		return
	}
	p.mu.Lock()
	already := p.storageLoaded
	p.mu.Unlock()
	if already {
		return
	}

	prefs := defaultPetPreferences()
	if raw, found, err := host.Storage().GetSetting(ctx, settingKeyPrefs); err == nil && found && strings.TrimSpace(raw) != "" {
		var parsed PetPreferences
		if json.Unmarshal([]byte(raw), &parsed) == nil {
			prefs = normalizePrefs(parsed)
		}
	}

	var customs []CustomAppearanceMeta
	if raw, found, err := host.Storage().GetSetting(ctx, settingKeyCustomAppearances); err == nil && found && strings.TrimSpace(raw) != "" {
		_ = json.Unmarshal([]byte(raw), &customs)
	}

	p.mu.Lock()
	p.prefs = prefs
	p.customAppearances = customs
	p.storageLoaded = true
	p.mu.Unlock()
}

func (p *Plugin) persistPrefs(ctx context.Context, host *pluginsdk.HostClient, prefs PetPreferences) error {
	if host == nil {
		return nil
	}
	raw, err := json.Marshal(prefs)
	if err != nil {
		return err
	}
	_, err = host.Storage().SetSetting(ctx, &pluginv1.SetSettingRequest{
		Key:       settingKeyPrefs,
		ValueJson: string(raw),
	})
	return err
}

func (p *Plugin) persistCustomAppearancesIndex(ctx context.Context, host *pluginsdk.HostClient, list []CustomAppearanceMeta) error {
	if host == nil {
		return nil
	}
	raw, err := json.Marshal(list)
	if err != nil {
		return err
	}
	_, err = host.Storage().SetSetting(ctx, &pluginv1.SetSettingRequest{
		Key:       settingKeyCustomAppearances,
		ValueJson: string(raw),
	})
	return err
}

func (p *Plugin) saveAppearanceChunks(ctx context.Context, host *pluginsdk.HostClient, id, b64 string) (int, error) {
	if host == nil {
		return 0, nil
	}
	chunks := 0
	for off := 0; off < len(b64); off += appearanceChunkChars {
		end := min(off+appearanceChunkChars, len(b64))
		valRaw, _ := json.Marshal(b64[off:end])
		key := fmt.Sprintf("%s%s:%d", settingPrefixAppearanceChunk, id, chunks)
		if _, err := host.Storage().SetSetting(ctx, &pluginv1.SetSettingRequest{
			Key:       key,
			ValueJson: string(valRaw),
		}); err != nil {
			return chunks, err
		}
		chunks++
	}
	return chunks, nil
}

func (p *Plugin) loadAppearanceDataURL(ctx context.Context, host *pluginsdk.HostClient, meta CustomAppearanceMeta) (string, error) {
	if host == nil || meta.ChunkCount <= 0 {
		return "", errors.New("appearance storage unavailable")
	}
	var b strings.Builder
	for i := range meta.ChunkCount {
		key := fmt.Sprintf("%s%s:%d", settingPrefixAppearanceChunk, meta.ID, i)
		raw, found, err := host.Storage().GetSetting(ctx, key)
		if err != nil || !found {
			return "", fmt.Errorf("missing appearance chunk %d", i)
		}
		var seg string
		if err := json.Unmarshal([]byte(raw), &seg); err != nil {
			return "", err
		}
		b.WriteString(seg)
	}
	mime := "image/png"
	if meta.ImageFormat == "webp" {
		mime = "image/webp"
	}
	return "data:" + mime + ";base64," + b.String(), nil
}

func (p *Plugin) deleteAppearanceChunks(ctx context.Context, host *pluginsdk.HostClient, meta CustomAppearanceMeta) {
	if host == nil {
		return
	}
	for i := range meta.ChunkCount {
		key := fmt.Sprintf("%s%s:%d", settingPrefixAppearanceChunk, meta.ID, i)
		_, _ = host.Storage().DeleteSetting(ctx, &pluginv1.DeleteSettingRequest{Key: key})
	}
}

func extractStringField(m map[string]any, keys ...string) string {
	if len(m) == 0 {
		return ""
	}
	for _, k := range keys {
		if v, ok := m[k]; ok {
			if s, isStr := v.(string); isStr && strings.TrimSpace(s) != "" {
				return strings.TrimSpace(s)
			}
		}
	}
	return ""
}

// decodeAndValidateSpriteBase64 纯标准库校验自定义 Codex v1/v2 图集数据（PNG IHDR 或 WebP VP8/VP8L/VP8X）。
func decodeAndValidateSpriteBase64(rawInput string) (cleanB64 string, version, rows int, format string, width, height uint32, err error) {
	trimmed := strings.TrimSpace(rawInput)
	if idx := strings.Index(trimmed, ";base64,"); idx >= 0 {
		trimmed = trimmed[idx+len(";base64,"):]
	}
	decoded, err := base64.StdEncoding.DecodeString(trimmed)
	if err != nil {
		return "", 0, 0, "", 0, 0, errors.New("invalid base64 image payload")
	}
	if len(decoded) == 0 || len(decoded) > maxCustomSpriteRawBytes {
		return "", 0, 0, "", 0, 0, errors.New("image exceeds size limit")
	}
	width, height, format, err = parseSpriteHeader(decoded)
	if err != nil {
		return "", 0, 0, "", 0, 0, err
	}
	switch {
	case width == 1536 && height == 1872:
		return trimmed, 1, 9, format, width, height, nil
	case width == 1536 && height == 2288:
		return trimmed, 2, 11, format, width, height, nil
	default:
		return "", 0, 0, "", 0, 0, fmt.Errorf("invalid sprite dimensions %dx%d", width, height)
	}
}

func parseSpriteHeader(header []byte) (width, height uint32, format string, err error) {
	if len(header) >= 24 &&
		header[0] == 0x89 && header[1] == 'P' && header[2] == 'N' && header[3] == 'G' &&
		header[4] == 0x0d && header[5] == 0x0a && header[6] == 0x1a && header[7] == 0x0a &&
		binary.BigEndian.Uint32(header[8:12]) >= 13 && string(header[12:16]) == "IHDR" {
		w := binary.BigEndian.Uint32(header[16:20])
		h := binary.BigEndian.Uint32(header[20:24])
		if w > 0 && h > 0 {
			return w, h, "png", nil
		}
	}
	if len(header) >= 16 && string(header[0:4]) == "RIFF" && string(header[8:12]) == "WEBP" {
		switch string(header[12:16]) {
		case "VP8X":
			if len(header) >= 30 && binary.LittleEndian.Uint32(header[16:20]) >= 10 {
				w := (uint32(header[24]) | uint32(header[25])<<8 | uint32(header[26])<<16) + 1
				h := (uint32(header[27]) | uint32(header[28])<<8 | uint32(header[29])<<16) + 1
				return w, h, "webp", nil
			}
		case "VP8L":
			if len(header) >= 25 && binary.LittleEndian.Uint32(header[16:20]) >= 5 && header[20] == 0x2f {
				bits := binary.LittleEndian.Uint32(header[21:25])
				return (bits & 0x3FFF) + 1, ((bits >> 14) & 0x3FFF) + 1, "webp", nil
			}
		case "VP8 ":
			if len(header) >= 30 && binary.LittleEndian.Uint32(header[16:20]) >= 10 &&
				header[20]&0x01 == 0 && header[23] == 0x9d && header[24] == 0x01 && header[25] == 0x2a {
				w := uint32(binary.LittleEndian.Uint16(header[26:28]) & 0x3FFF)
				h := uint32(binary.LittleEndian.Uint16(header[28:30]) & 0x3FFF)
				if w > 0 && h > 0 {
					return w, h, "webp", nil
				}
			}
		}
	}
	return 0, 0, "", errors.New("unsupported sprite header")
}
