package config

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/redact"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出诊断日志预算常量、插件日志契约与 RPC 实现
// ==============================

const (
	// DefaultDiagnosticLogMaxBytes 是 ExportDiagnosticLogs 响应的默认日志正文总字节预算（4 MiB）。
	DefaultDiagnosticLogMaxBytes = 4 * 1024 * 1024
	// HardDiagnosticLogMaxBytes 是服务端允许单次导出返回的最大日志正文总字节硬上限（8 MiB）。
	HardDiagnosticLogMaxBytes = 8 * 1024 * 1024
	// MaxDiagnosticPluginLogs 是单次诊断导出最多收录的近期插件结构化日志条数。
	MaxDiagnosticPluginLogs = 200
	// DiagnosticLogTruncatedBanner 是日志因预算限制发生尾部截断时插入的首行提示。
	DiagnosticLogTruncatedBanner = "[... older log entries omitted to stay within diagnostic export size budget ...]\n"
)

// DiagnosticPluginLog 描述供 ConfigService 诊断导出读取的一条插件结构化日志记录（解耦 plugin 包）。
type DiagnosticPluginLog struct {
	PluginID    string            // 产生该日志条目的插件唯一标识
	Level       string            // 日志级别（如 INFO、WARN、ERROR）
	Message     string            // 单条日志正文消息（导出前将再经统一脱敏清洗）
	Fields      map[string]string // 附加的结构化键值诊断字段
	TimestampMs int64             // 记录产生时的 Unix 毫秒时间戳
}

// PluginLogsProvider 返回按时间正序排列的近期插件结构化日志（最多 limit 条）。
type PluginLogsProvider func(limit int) []DiagnosticPluginLog

// RuntimeLogMetadata 提供当前守护进程实例的版本与代际元数据，用于填充诊断导出信封。
type RuntimeLogMetadata struct {
	DaemonID      string // 宿主机持久化节点唯一标识
	DaemonVersion string // 当前运行二进制的语义化版本号
	DaemonEpoch   string // 当前守护进程启动代际标识
}

// WithPluginLogsProvider 挂载近期插件结构化日志只读查询钩子，供 ExportDiagnosticLogs 收录插件日志。
func (h *ConfigServiceHandler) WithPluginLogsProvider(fn PluginLogsProvider) *ConfigServiceHandler {
	h.pluginLogsFn = fn
	return h
}

// WithRuntimeMetadata 注入当前守护进程的节点标识、版本号与启动代际元数据，供 ExportDiagnosticLogs 返回。
func (h *ConfigServiceHandler) WithRuntimeMetadata(meta RuntimeLogMetadata) *ConfigServiceHandler {
	h.runtimeMeta = meta
	return h
}

// ExportDiagnosticLogs 以白名单尾读、时间窗过滤与强脱敏策略打包守护进程运行日志、
// 近期插件日志与健康自检摘要，供桌面端（本机/远端）与纯静态 Web SPA 安全下载（design/0077）。
func (h *ConfigServiceHandler) ExportDiagnosticLogs(ctx context.Context, req *corev1.ExportDiagnosticLogsRequest) (*corev1.ExportDiagnosticLogsResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}

	var sinceUnixMs int64
	var requestedBudget uint32
	var includePluginLogs bool
	var includeDiagnostics bool
	var maskHomeDir bool
	if req != nil {
		sinceUnixMs = req.GetSinceUnixMs()
		requestedBudget = req.GetMaxTotalBytes()
		includePluginLogs = req.GetIncludePluginLogs()
		includeDiagnostics = req.GetIncludeDiagnostics()
		maskHomeDir = req.GetMaskHomeDir()
	}

	budget := int(requestedBudget)
	if budget <= 0 {
		budget = DefaultDiagnosticLogMaxBytes
	}
	if budget > HardDiagnosticLogMaxBytes {
		budget = HardDiagnosticLogMaxBytes
	}

	paths := h.manager.Paths()
	redactOpts := redact.Options{
		MaskHomeDir: maskHomeDir,
		HomeDirs:    collectHomeDirsForRedaction(paths.HomeDir),
	}

	resp := &corev1.ExportDiagnosticLogsResponse{
		GeneratedAtUnixMs: time.Now().UTC().UnixMilli(),
		DaemonId:          strings.TrimSpace(h.runtimeMeta.DaemonID),
		DaemonVersion:     strings.TrimSpace(h.runtimeMeta.DaemonVersion),
		DaemonEpoch:       strings.TrimSpace(h.runtimeMeta.DaemonEpoch),
		Goos:              runtime.GOOS,
		Goarch:            runtime.GOARCH,
	}
	if resp.DaemonId == "" {
		if ident, err := h.manager.Identity(ctx); err == nil && ident != nil {
			resp.DaemonId = strings.TrimSpace(ident.DaemonID)
		}
	}

	remaining := budget
	var totalRedactions uint32

	// 1. 按白名单顺序读取 daemon.log（优先最新）与 daemon.log.1（按时间窗与剩余预算按需补齐）。
	logSources := []struct {
		diskName    string
		archiveName string
	}{
		{diskName: "daemon.log", archiveName: "daemon.log"},
		{diskName: "daemon.log.1", archiveName: "daemon.1.log"},
	}

	for _, src := range logSources {
		if remaining <= 0 {
			resp.Warnings = append(resp.Warnings, fmt.Sprintf("budget_exhausted_skipped:%s", src.archiveName))
			break
		}
		fullPath := filepath.Join(paths.LogsDir, src.diskName)
		fileItem, warnCode := readAndRedactLogFile(fullPath, src.archiveName, sinceUnixMs, remaining, redactOpts)
		if warnCode != "" {
			resp.Warnings = append(resp.Warnings, warnCode)
		}
		if fileItem == nil {
			continue
		}
		remaining -= len(fileItem.Content)
		totalRedactions += fileItem.RedactionCount
		resp.Files = append(resp.Files, fileItem)
	}

	// 2. 按需收录近期插件结构化日志。
	if includePluginLogs && h.pluginLogsFn != nil && remaining > 0 {
		pluginFile := buildRedactedPluginLogsFile(h.pluginLogsFn(MaxDiagnosticPluginLogs), sinceUnixMs, remaining, redactOpts)
		if pluginFile != nil {
			remaining -= len(pluginFile.Content)
			totalRedactions += pluginFile.RedactionCount
			resp.Files = append(resp.Files, pluginFile)
		}
	}

	// 3. 按需收录严格脱敏后的 GetDiagnostics 自检结果。
	if includeDiagnostics {
		diag, err := h.manager.Diagnostics(ctx, h.store)
		if err != nil {
			resp.Warnings = append(resp.Warnings, "diagnostics_unavailable")
		} else if diag != nil {
			sanitizedDiag, diagHits := sanitizeDiagnosticsResponse(diag, redactOpts)
			resp.Diagnostics = sanitizedDiag
			totalRedactions += diagHits
		}
	}

	resp.TotalRedactionCount = totalRedactions
	return resp, nil
}

// ==============================
// 私有安全尾读、时间窗过滤与脱敏辅助
// ==============================

func collectHomeDirsForRedaction(configHome string) []string {
	var homes []string
	if trimmed := strings.TrimSpace(configHome); trimmed != "" {
		homes = append(homes, trimmed)
	}
	if osHome, err := os.UserHomeDir(); err == nil && strings.TrimSpace(osHome) != "" {
		homes = append(homes, strings.TrimSpace(osHome))
	}
	return homes
}

func readAndRedactLogFile(
	fullPath string,
	archiveName string,
	sinceUnixMs int64,
	budgetBytes int,
	redactOpts redact.Options,
) (*corev1.DiagnosticLogFile, string) {
	info, err := os.Lstat(fullPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, ""
		}
		return nil, fmt.Sprintf("log_stat_failed:%s", archiveName)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, fmt.Sprintf("skipped_non_regular_log_file:%s", archiveName)
	}
	modMs := info.ModTime().UTC().UnixMilli()
	if sinceUnixMs > 0 && modMs > 0 && modMs < sinceUnixMs {
		return nil, ""
	}

	raw, truncated, readErr := readRegularLogTail(fullPath, info.Size(), budgetBytes)
	if readErr != nil {
		return nil, fmt.Sprintf("log_read_failed:%s", archiveName)
	}
	validUTF8 := strings.ToValidUTF8(raw, "\uFFFD")
	filtered := filterLogLinesSince(validUTF8, sinceUnixMs)
	if strings.TrimSpace(filtered) == "" {
		return nil, ""
	}
	cleaned, hits := redact.SanitizeTextWithOptions(filtered, redactOpts)
	if truncated {
		cleaned = DiagnosticLogTruncatedBanner + cleaned
	}
	return &corev1.DiagnosticLogFile{
		Name:           archiveName,
		Content:        cleaned,
		OriginalBytes:  uint64(max(0, info.Size())),
		Truncated:      truncated,
		RedactionCount: uint32(max(0, hits)),
		ModifiedUnixMs: modMs,
	}, ""
}

func readRegularLogTail(fullPath string, fileSize int64, maxBytes int) (string, bool, error) {
	if maxBytes <= 0 {
		return "", fileSize > 0, nil
	}
	f, err := os.Open(fullPath)
	if err != nil {
		return "", false, err
	}
	defer func() { _ = f.Close() }()

	if fileSize <= 0 {
		if st, stErr := f.Stat(); stErr == nil {
			fileSize = st.Size()
		}
	}
	if fileSize <= 0 {
		return "", false, nil
	}

	truncated := false
	var startOffset int64
	if fileSize > int64(maxBytes) {
		startOffset = fileSize - int64(maxBytes)
		truncated = true
	}
	if startOffset > 0 {
		if _, err := f.Seek(startOffset, io.SeekStart); err != nil {
			return "", false, err
		}
	}
	data, err := io.ReadAll(io.LimitReader(f, int64(maxBytes)+1))
	if err != nil {
		return "", false, err
	}
	if len(data) > maxBytes {
		data = data[len(data)-maxBytes:]
		truncated = true
	}
	if truncated {
		// 跳过可能被截断的首个残缺行，保证按行与 UTF-8 边界输出。
		if nl := strings.IndexByte(string(data), '\n'); nl >= 0 && nl+1 < len(data) {
			data = data[nl+1:]
		}
	}
	return string(data), truncated, nil
}

// filterLogLinesSince 按行首时间戳筛选日志（兼容 slog time=... 与 [ISO8601] 格式），
// 无时间戳的续行（如多行堆栈）继承前一条带时间戳日志的归属时间。
func filterLogLinesSince(content string, sinceUnixMs int64) string {
	if sinceUnixMs <= 0 || content == "" {
		return content
	}
	lines := strings.Split(content, "\n")
	var kept []string
	var lastKnownMs int64
	hasTimestamped := false

	for _, line := range lines {
		if tsMs, ok := parseLogLineTimestampMs(line); ok {
			hasTimestamped = true
			lastKnownMs = tsMs
			if tsMs >= sinceUnixMs {
				kept = append(kept, line)
			}
			continue
		}
		if hasTimestamped {
			if lastKnownMs >= sinceUnixMs {
				kept = append(kept, line)
			}
		} else {
			kept = append(kept, line)
		}
	}
	return strings.TrimRight(strings.Join(kept, "\n"), "\n") + "\n"
}

func parseLogLineTimestampMs(line string) (int64, bool) {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" {
		return 0, false
	}
	// 1. slog.NewTextHandler 格式：time=2026-12-21T21:30:01.123456+08:00 ...
	if strings.HasPrefix(trimmed, "time=") {
		rest := trimmed[len("time="):]
		token := rest
		if strings.HasPrefix(rest, `"`) {
			if end := strings.IndexByte(rest[1:], '"'); end >= 0 {
				token = rest[1 : 1+end]
			}
		} else if sp := strings.IndexAny(rest, " \t"); sp >= 0 {
			token = rest[:sp]
		}
		if t, err := time.Parse(time.RFC3339Nano, token); err == nil {
			return t.UTC().UnixMilli(), true
		}
	}
	// 2. 方括号 ISO8601 格式：[2026-12-21T13:30:01.123Z] [INFO] ...
	if strings.HasPrefix(trimmed, "[") {
		if closeIdx := strings.IndexByte(trimmed, ']'); closeIdx > 1 {
			token := trimmed[1:closeIdx]
			if t, err := time.Parse(time.RFC3339Nano, token); err == nil {
				return t.UTC().UnixMilli(), true
			}
		}
	}
	return 0, false
}

func buildRedactedPluginLogsFile(
	entries []DiagnosticPluginLog,
	sinceUnixMs int64,
	budgetBytes int,
	redactOpts redact.Options,
) *corev1.DiagnosticLogFile {
	if len(entries) == 0 || budgetBytes <= 0 {
		return nil
	}
	var b strings.Builder
	var newestMs int64
	for _, ent := range entries {
		if sinceUnixMs > 0 && ent.TimestampMs > 0 && ent.TimestampMs < sinceUnixMs {
			continue
		}
		if ent.TimestampMs > newestMs {
			newestMs = ent.TimestampMs
		}
		ts := time.UnixMilli(ent.TimestampMs).UTC().Format(time.RFC3339Nano)
		level := strings.ToUpper(strings.TrimSpace(ent.Level))
		if level == "" {
			level = "INFO"
		}
		b.WriteString("[")
		b.WriteString(ts)
		b.WriteString("] [")
		b.WriteString(level)
		b.WriteString("] [plugin:")
		b.WriteString(strings.TrimSpace(ent.PluginID))
		b.WriteString("] ")
		b.WriteString(strings.ReplaceAll(strings.ReplaceAll(ent.Message, "\r", " "), "\n", " "))
		if len(ent.Fields) > 0 {
			keys := make([]string, 0, len(ent.Fields))
			for k := range ent.Fields {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				b.WriteString(" ")
				b.WriteString(k)
				b.WriteString("=")
				b.WriteString(strings.ReplaceAll(strings.ReplaceAll(ent.Fields[k], "\r", " "), "\n", " "))
			}
		}
		b.WriteByte('\n')
	}
	raw := b.String()
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	origBytes := uint64(len(raw))
	truncated := false
	if len(raw) > budgetBytes {
		tail := raw[len(raw)-budgetBytes:]
		if nl := strings.IndexByte(tail, '\n'); nl >= 0 && nl+1 < len(tail) {
			tail = tail[nl+1:]
		}
		raw = tail
		truncated = true
	}
	cleaned, hits := redact.SanitizeTextWithOptions(raw, redactOpts)
	if truncated {
		cleaned = DiagnosticLogTruncatedBanner + cleaned
	}
	return &corev1.DiagnosticLogFile{
		Name:           "plugins.log",
		Content:        cleaned,
		OriginalBytes:  origBytes,
		Truncated:      truncated,
		RedactionCount: uint32(max(0, hits)),
		ModifiedUnixMs: newestMs,
	}
}

func sanitizeDiagnosticsResponse(in *corev1.GetDiagnosticsResponse, opts redact.Options) (*corev1.GetDiagnosticsResponse, uint32) {
	out, ok := proto.Clone(in).(*corev1.GetDiagnosticsResponse)
	if !ok || out == nil {
		return nil, 0
	}
	var total int
	clean := func(s string) string {
		c, n := redact.SanitizeTextWithOptions(s, opts)
		total += n
		return c
	}
	out.DaemonDir = clean(out.DaemonDir)
	out.SocketPath = clean(out.SocketPath)
	out.DatabasePath = clean(out.DatabasePath)
	out.InstructionPath = clean(out.InstructionPath)
	out.InstructionError = clean(out.InstructionError)
	for _, chk := range out.Checks {
		if chk == nil {
			continue
		}
		chk.Message = clean(chk.Message)
	}
	return out, uint32(max(0, total))
}
