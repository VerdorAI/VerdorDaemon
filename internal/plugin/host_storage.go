package plugin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/redact"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 导出插件私有存储配额常量与日志结构
// ==============================

// host.storage@v1 私有 KV/Setting 配额与日志限长常量（design/0014 §7.1.5）。
const (
	MaxPluginSettingKeyBytes   = 128          // 单个设置键名最大 UTF-8 字节长度
	MaxPluginSettingValueBytes = 64 * 1024    // 单条设置值 JSON 最大字节数（64 KiB）
	MaxPluginSettingsTotalSize = 1024 * 1024  // 单个插件 settings.json 全部值总容量上限（1 MiB）
	MaxPluginSettingsKeyCount  = 256          // 单个插件允许存储的最大键数量
	MaxPluginLogMessageBytes   = 4 * 1024     // 单条插件日志消息最大字节数（4 KiB）
	MaxPluginLogFields         = 16           // 单条插件日志允许携带的最大扩展字段数
	MaxPluginLogRingSize       = 256          // 内存环形诊断日志缓存保留的最大条目数
	pluginSettingsSchemaMarker = "__verdor_storage_v2__"
)

// PluginLogEntry 描述插件通过 EmitPluginLog 上报至宿主 L3 诊断视图的一条结构化日志。
type PluginLogEntry struct {
	PluginID      string            `json:"plugin_id"`
	WorkspaceRoot string            `json:"workspace_root,omitempty"`
	Level         string            `json:"level"`
	Message       string            `json:"message"`
	Fields        map[string]string `json:"fields,omitempty"`
	TimestampMs   int64             `json:"timestamp_unix_ms"`
}

// ==============================
// 导出 host.storage@v1 与日志回调处理器
// ==============================

// SetSettingForAuth 校验 `host.storage@v1` 与 `storage:own` 权限后，在插件隔离目录
// `<plugin-data>/<plugin-id>/settings.json` 中以原子覆写（0600、拒符号链接）写入非敏感 JSON 配置项。
// 支持基于 expected_revision 的乐观锁 CAS 校验，以及单键大小、键数与总容量配额保护。
func (h *HostCallbackHub) SetSettingForAuth(_ context.Context, auth *PluginSessionAuth, req *pluginv1.SetSettingRequest) (*pluginv1.SetSettingResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "set setting request is required")
	}
	key := strings.TrimSpace(req.GetKey())
	if err := validatePluginSettingKey(key); err != nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, err.Error())
	}
	// 对 verdor-github 认证协同键 gh_cli_disabled 允许仅持有 host.auth@v1 + auth:account + secret:github_token 时切换，
	// 避免用户关闭 storage:own 权限后断开连接再也无法重新启用本机 gh 登录态（P2-2 权限对称）。
	isGHCLIAuthToggle := auth.PluginID == ghCLIPluginID && key == ghCLIDisabledSettingKey &&
		auth.hasAbilityAndPermission(pluginsdk.AbilityHostAuth, "auth:account") &&
		auth.hasAbilityAndPermission(pluginsdk.AbilityHostSecret, "secret:"+ghCLISecretKey)
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostStorage, "storage:own") && !isGHCLIAuthToggle {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks storage:own permission (host.storage@v1)", auth.PluginID))
	}
	valRaw := strings.TrimSpace(req.GetValueJson())
	if valRaw == "" {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "value_json is required")
	}
	if len(valRaw) > MaxPluginSettingValueBytes {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_QUOTA_EXCEEDED,
			fmt.Sprintf("setting value exceeds max size of %d bytes", MaxPluginSettingValueBytes))
	}
	if !json.Valid([]byte(valRaw)) {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "value_json must be valid JSON")
	}
	if strings.TrimSpace(auth.DataDir) == "" {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "plugin data directory unavailable")
	}

	h.storageMu.Lock()

	doc, err := loadPluginSettingsDoc(auth.DataDir)
	if err != nil {
		h.storageMu.Unlock()
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INTERNAL, fmt.Sprintf("read plugin settings: %v", err))
	}

	existing, exists := doc.Entries[key]
	if req.GetExpectedRevision() > 0 {
		if !exists || existing.Revision != req.GetExpectedRevision() {
			h.storageMu.Unlock()
			return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_CONFLICT,
				fmt.Sprintf("setting %q revision mismatch (expected=%d actual=%d)", key, req.GetExpectedRevision(), existing.Revision))
		}
	}

	if !exists && len(doc.Entries) >= MaxPluginSettingsKeyCount {
		h.storageMu.Unlock()
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_QUOTA_EXCEEDED,
			fmt.Sprintf("plugin settings key count limit (%d) exceeded", MaxPluginSettingsKeyCount))
	}

	// 计算更新后的总字节数并检查 1 MiB 配额。
	var nextTotal int
	for k, ent := range doc.Entries {
		if k == key {
			continue
		}
		nextTotal += len(k) + len(ent.ValueJSON)
	}
	nextTotal += len(key) + len(valRaw)
	if nextTotal > MaxPluginSettingsTotalSize {
		h.storageMu.Unlock()
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_QUOTA_EXCEEDED,
			fmt.Sprintf("plugin settings total storage quota (%d bytes) exceeded", MaxPluginSettingsTotalSize))
	}

	nextRev := existing.Revision + 1
	doc.Entries[key] = storedSettingEntry{
		ValueJSON:     valRaw,
		Revision:      nextRev,
		UpdatedUnixMs: time.Now().UnixMilli(),
	}

	if err := savePluginSettingsDoc(auth.DataDir, doc); err != nil {
		h.storageMu.Unlock()
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INTERNAL, fmt.Sprintf("write plugin settings: %v", err))
	}
	h.storageMu.Unlock()
	if auth.PluginID == ghCLIPluginID && key == ghCLIDisabledSettingKey {
		var flag bool
		if json.Unmarshal([]byte(valRaw), &flag) == nil {
			h.setGHCLIDisabledAuthMarker(auth.DataDir, flag)
		}
		h.invalidateGHCLIAuthCache()
	} else if auth.PluginID == ghCLIPluginID && key == ghCLIHostSettingKey {
		h.invalidateGHCLIAuthCache()
	}
	h.notifyStorageChanged(auth, key)
	return &pluginv1.SetSettingResponse{
		Ok:       true,
		Revision: nextRev,
	}, nil
}

// DeleteSettingForAuth 校验 `host.storage@v1` 与 `storage:own` 权限后，从插件隔离 settings.json 删除指定键，
// 可选支持 expected_revision CAS 校验。
func (h *HostCallbackHub) DeleteSettingForAuth(_ context.Context, auth *PluginSessionAuth, req *pluginv1.DeleteSettingRequest) (*pluginv1.DeleteSettingResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostStorage, "storage:own") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks storage:own permission (host.storage@v1)", auth.PluginID))
	}
	if req == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "delete setting request is required")
	}
	key := strings.TrimSpace(req.GetKey())
	if err := validatePluginSettingKey(key); err != nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, err.Error())
	}
	if strings.TrimSpace(auth.DataDir) == "" {
		return &pluginv1.DeleteSettingResponse{Ok: true, Deleted: false}, nil
	}

	h.storageMu.Lock()

	doc, err := loadPluginSettingsDoc(auth.DataDir)
	if err != nil {
		h.storageMu.Unlock()
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INTERNAL, fmt.Sprintf("read plugin settings: %v", err))
	}
	existing, exists := doc.Entries[key]
	if !exists {
		h.storageMu.Unlock()
		if req.GetExpectedRevision() > 0 {
			return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_CONFLICT,
				fmt.Sprintf("setting %q not found for expected revision %d", key, req.GetExpectedRevision()))
		}
		return &pluginv1.DeleteSettingResponse{Ok: true, Deleted: false}, nil
	}
	if req.GetExpectedRevision() > 0 && existing.Revision != req.GetExpectedRevision() {
		h.storageMu.Unlock()
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_CONFLICT,
			fmt.Sprintf("setting %q revision mismatch (expected=%d actual=%d)", key, req.GetExpectedRevision(), existing.Revision))
	}

	delete(doc.Entries, key)
	if err := savePluginSettingsDoc(auth.DataDir, doc); err != nil {
		h.storageMu.Unlock()
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INTERNAL, fmt.Sprintf("write plugin settings: %v", err))
	}
	h.storageMu.Unlock()
	if auth.PluginID == ghCLIPluginID && key == ghCLIDisabledSettingKey {
		h.setGHCLIDisabledAuthMarker(auth.DataDir, false)
		h.invalidateGHCLIAuthCache()
	} else if auth.PluginID == ghCLIPluginID && key == ghCLIHostSettingKey {
		h.invalidateGHCLIAuthCache()
	}
	h.notifyStorageChanged(auth, key)
	return &pluginv1.DeleteSettingResponse{
		Ok:      true,
		Deleted: true,
	}, nil
}

// ListSettingsForAuth 校验 `host.storage@v1` 与 `storage:own` 权限后，按字典序分页列举插件私有配置项及配额占用。
func (h *HostCallbackHub) ListSettingsForAuth(_ context.Context, auth *PluginSessionAuth, req *pluginv1.ListSettingsRequest) (*pluginv1.ListSettingsResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostStorage, "storage:own") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks storage:own permission (host.storage@v1)", auth.PluginID))
	}
	if strings.TrimSpace(auth.DataDir) == "" {
		return &pluginv1.ListSettingsResponse{}, nil
	}

	h.storageMu.Lock()
	doc, err := loadPluginSettingsDoc(auth.DataDir)
	h.storageMu.Unlock()
	if err != nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INTERNAL, fmt.Sprintf("read plugin settings: %v", err))
	}

	prefix := ""
	limit := 50
	offset := 0
	if req != nil {
		prefix = strings.TrimSpace(req.GetPrefix())
		if req.GetLimit() > 0 {
			limit = int(req.GetLimit())
		}
		if limit > 256 {
			limit = 256
		}
		if cur := strings.TrimSpace(req.GetCursor()); cur != "" {
			if parsed, parseErr := strconv.Atoi(cur); parseErr == nil && parsed >= 0 {
				offset = parsed
			}
		}
	}

	var totalBytes uint64
	keys := make([]string, 0, len(doc.Entries))
	for k, ent := range doc.Entries {
		totalBytes += uint64(len(k) + len(ent.ValueJSON))
		if prefix != "" && !strings.HasPrefix(k, prefix) {
			continue
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)

	if offset > len(keys) {
		offset = len(keys)
	}
	end := offset + limit
	nextCursor := ""
	if end < len(keys) {
		nextCursor = strconv.Itoa(end)
	} else {
		end = len(keys)
	}

	entries := make([]*pluginv1.PluginSettingEntry, 0, end-offset)
	for _, k := range keys[offset:end] {
		ent := doc.Entries[k]
		entries = append(entries, &pluginv1.PluginSettingEntry{
			Key:           k,
			ValueJson:     ent.ValueJSON,
			Revision:      ent.Revision,
			UpdatedUnixMs: ent.UpdatedUnixMs,
		})
	}
	return &pluginv1.ListSettingsResponse{
		Entries:    entries,
		NextCursor: nextCursor,
		TotalBytes: totalBytes,
		TotalKeys:  uint32(len(doc.Entries)),
	}, nil
}

// EmitPluginLogForAuth 接收来自 gRPC 或 WASM 插件的结构化运行日志，经限长裁剪后归档至宿主 L3 诊断环缓存。
func (h *HostCallbackHub) EmitPluginLogForAuth(_ context.Context, auth *PluginSessionAuth, req *pluginv1.EmitPluginLogRequest) (*pluginv1.EmitPluginLogResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.GetMessage()) == "" {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "log message is required")
	}

	msg := strings.TrimSpace(redact.SanitizeText(req.GetMessage()))
	if len(msg) > MaxPluginLogMessageBytes {
		msg = msg[:MaxPluginLogMessageBytes]
	}

	level := "info"
	switch req.GetLevel() {
	case pluginv1.PluginLogLevel_PLUGIN_LOG_LEVEL_DEBUG:
		level = "debug"
	case pluginv1.PluginLogLevel_PLUGIN_LOG_LEVEL_INFO:
		level = "info"
	case pluginv1.PluginLogLevel_PLUGIN_LOG_LEVEL_WARN:
		level = "warn"
	case pluginv1.PluginLogLevel_PLUGIN_LOG_LEVEL_ERROR:
		level = "error"
	}

	var fields map[string]string
	if rawFields := req.GetFields(); len(rawFields) > 0 {
		fields = make(map[string]string, min(len(rawFields), MaxPluginLogFields))
		keys := make([]string, 0, len(rawFields))
		for k := range rawFields {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if len(fields) >= MaxPluginLogFields {
				break
			}
			v := redact.SanitizeText(rawFields[k])
			if len(v) > 512 {
				v = v[:512]
			}
			fields[k] = v
		}
	}

	entry := PluginLogEntry{
		PluginID:      auth.PluginID,
		WorkspaceRoot: auth.WorkspaceRoot,
		Level:         level,
		Message:       msg,
		Fields:        fields,
		TimestampMs:   time.Now().UnixMilli(),
	}

	h.logMu.Lock()
	if len(h.logs) >= MaxPluginLogRingSize {
		copy(h.logs, h.logs[1:])
		h.logs[len(h.logs)-1] = entry
	} else {
		h.logs = append(h.logs, entry)
	}
	sink := h.logSink
	h.logMu.Unlock()

	if sink != nil {
		sink(entry)
	}
	return &pluginv1.EmitPluginLogResponse{Ok: true}, nil
}

// RecentPluginLogs 返回宿主缓存的最近插件结构化日志切片（按 pluginID 可选过滤，供 L3 诊断视图消费）。
func (h *HostCallbackHub) RecentPluginLogs(pluginID string, limit int) []PluginLogEntry {
	pid := strings.TrimSpace(pluginID)
	if limit <= 0 {
		limit = 50
	}
	h.logMu.Lock()
	defer h.logMu.Unlock()

	out := make([]PluginLogEntry, 0, min(len(h.logs), limit))
	for i := len(h.logs) - 1; i >= 0 && len(out) < limit; i-- {
		if pid != "" && h.logs[i].PluginID != pid {
			continue
		}
		out = append(out, h.logs[i])
	}
	return out
}

// SetPluginLogSink 注册可选的插件结构化日志接收回调。
func (h *HostCallbackHub) SetPluginLogSink(fn func(PluginLogEntry)) {
	h.logMu.Lock()
	h.logSink = fn
	h.logMu.Unlock()
}

// ==============================
// 私有 settings.json 持久化与兼容读写辅助
// ==============================

type storedSettingEntry struct {
	ValueJSON     string `json:"value_json"`
	Revision      uint64 `json:"revision"`
	UpdatedUnixMs int64  `json:"updated_unix_ms"`
}

type pluginSettingsDoc struct {
	Entries map[string]storedSettingEntry
}

func validatePluginSettingKey(key string) error {
	if key == "" {
		return errors.New("setting key is required")
	}
	if len(key) > MaxPluginSettingKeyBytes {
		return fmt.Errorf("setting key exceeds max length of %d bytes", MaxPluginSettingKeyBytes)
	}
	if key == pluginSettingsSchemaMarker || strings.ContainsAny(key, "\x00\r\n") {
		return fmt.Errorf("invalid setting key %q", key)
	}
	return nil
}

func loadPluginSettingsDoc(dataDir string) (*pluginSettingsDoc, error) {
	doc := &pluginSettingsDoc{Entries: make(map[string]storedSettingEntry)}
	settingsPath := filepath.Join(dataDir, "settings.json")
	raw, err := readRegularFileNoSymlink(settingsPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return doc, nil
		}
		return nil, err
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return doc, nil
	}

	var rawMap map[string]json.RawMessage
	if err := json.Unmarshal(raw, &rawMap); err != nil {
		return nil, err
	}

	// 新版 v2 信封格式：{"__verdor_storage_v2__": true, "entries": {...}}
	if _, isV2 := rawMap[pluginSettingsSchemaMarker]; isV2 {
		var envelope struct {
			Entries map[string]storedSettingEntry `json:"entries"`
		}
		if err := json.Unmarshal(raw, &envelope); err != nil {
			return nil, err
		}
		for k, ent := range envelope.Entries {
			if ent.Revision == 0 {
				ent.Revision = 1
			}
			doc.Entries[k] = ent
		}
		return doc, nil
	}

	// 兼容既有纯扁平 JSON 对象格式：{"key": <any-json>}
	for k, v := range rawMap {
		doc.Entries[k] = storedSettingEntry{
			ValueJSON: string(v),
			Revision:  1,
		}
	}
	return doc, nil
}

func savePluginSettingsDoc(dataDir string, doc *pluginSettingsDoc) error {
	if err := ensurePrivateRealDir(dataDir); err != nil {
		return err
	}
	settingsPath := filepath.Join(dataDir, "settings.json")
	// 拒绝写入已存在的符号链接，防止目录逃逸覆写宿主机任意文件。
	if info, err := os.Lstat(settingsPath); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return errors.New("settings.json must be a regular non-symlink file")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("stat settings.json: %w", err)
	}

	envelope := map[string]any{
		pluginSettingsSchemaMarker: true,
		"entries":                  doc.Entries,
	}
	payload, err := json.MarshalIndent(envelope, "", "  ")
	if err != nil {
		return err
	}
	payload = append(payload, '\n')

	tmp, err := os.CreateTemp(dataDir, ".settings-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp settings file: %w", err)
	}
	tmpName := tmp.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpName)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("chmod temp settings file: %w", err)
	}
	if _, err := tmp.Write(payload); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp settings file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp settings file: %w", err)
	}
	if err := os.Rename(tmpName, settingsPath); err != nil {
		return fmt.Errorf("rename temp settings file: %w", err)
	}
	cleanupTmp = false
	return nil
}
