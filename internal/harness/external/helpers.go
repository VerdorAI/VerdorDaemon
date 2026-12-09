package external

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 私有默认缓冲与超时常量
// ==============================

const (
	defaultStderrTailBytes  = 16 * 1024              // 子进程 stderr 尾部诊断环形缓冲默认容量（字节）
	defaultACPInterruptWait = 3 * time.Second        // ACP 发送取消通知后等待 Turn 自动收敛的宽限窗口
	defaultACPCloseRPCWait  = 500 * time.Millisecond // ACP 会话关闭前发送 session/close RPC 的最大等待时长
	defaultEventBufSize     = 256                    // 规范化事件流输出通道的默认缓冲容量
)

// ==============================
// 私有进程解析与选项工具函数
// ==============================

func rawJSONToString(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	return string(trimmed)
}

func resolveExecutable(cmd string) (string, error) {
	trimmed := strings.TrimSpace(cmd)
	if trimmed == "" {
		return "", errors.New("empty command")
	}
	if strings.ContainsRune(trimmed, os.PathSeparator) || filepath.IsAbs(trimmed) {
		info, err := os.Stat(trimmed)
		if err != nil {
			return "", err
		}
		if info.IsDir() {
			return "", fmt.Errorf("%q is a directory", trimmed)
		}
		if info.Mode()&0o111 == 0 {
			return "", fmt.Errorf("%q is not executable", trimmed)
		}
		return filepath.Abs(trimmed)
	}
	return exec.LookPath(trimmed)
}

func parseArgsOption(raw string) []string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	if strings.HasPrefix(trimmed, "[") {
		var list []string
		if err := json.Unmarshal([]byte(trimmed), &list); err == nil {
			return list
		}
	}
	return strings.Fields(trimmed)
}

func parseListOption(raw string) []string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	if strings.HasPrefix(trimmed, "[") {
		var list []string
		if err := json.Unmarshal([]byte(trimmed), &list); err == nil {
			out := make([]string, 0, len(list))
			for _, item := range list {
				if s := strings.TrimSpace(item); s != "" {
					out = append(out, s)
				}
			}
			return out
		}
	}
	parts := strings.Split(trimmed, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if s := strings.TrimSpace(p); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func buildProcessEnv(cfg *contracts.HarnessConfigEntry, opts map[string]string) []string {
	extra := make(map[string]string)
	addEnvMap := func(m map[string]string) {
		for k, v := range m {
			if strings.HasPrefix(k, "env.") {
				key := strings.TrimSpace(strings.TrimPrefix(k, "env."))
				if key != "" {
					extra[key] = v
				}
			} else if strings.HasPrefix(k, "env_") {
				key := strings.TrimSpace(strings.TrimPrefix(k, "env_"))
				if key != "" {
					extra[key] = v
				}
			}
		}
		if rawJSON := strings.TrimSpace(m["env"]); rawJSON != "" && strings.HasPrefix(rawJSON, "{") {
			var parsed map[string]string
			if err := json.Unmarshal([]byte(rawJSON), &parsed); err == nil {
				for k, v := range parsed {
					if strings.TrimSpace(k) != "" {
						extra[k] = v
					}
				}
			}
		}
	}
	if cfg != nil && len(cfg.Options) > 0 {
		addEnvMap(cfg.Options)
	}
	if len(opts) > 0 {
		addEnvMap(opts)
	}
	if len(extra) == 0 {
		return nil
	}

	base := os.Environ()
	merged := make([]string, 0, len(base)+len(extra))
	for _, kv := range base {
		k, _, _ := strings.Cut(kv, "=")
		if _, overridden := extra[k]; overridden {
			continue
		}
		merged = append(merged, kv)
	}
	for k, v := range extra {
		merged = append(merged, k+"="+v)
	}
	return merged
}

func optionValue(m map[string]string, key string) string {
	if len(m) == 0 {
		return ""
	}
	return strings.TrimSpace(m[key])
}

func configOption(cfg *contracts.HarnessConfigEntry, key string) string {
	if cfg == nil {
		return ""
	}
	return optionValue(cfg.Options, key)
}

func configPermissionMode(cfg *contracts.HarnessConfigEntry) string {
	if cfg == nil {
		return ""
	}
	return strings.TrimSpace(cfg.DefaultPermissionMode)
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func isTruthyOption(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

// composeEffectiveSystemPrompt 将轻量已登记项目库摘要温和拼入既有系统提示词末尾，
// 绝不覆盖原始全局指令或仓库 AGENTS.md。
func composeEffectiveSystemPrompt(basePrompt, registeredReposSummary string) string {
	base := strings.TrimSpace(basePrompt)
	summary := strings.TrimSpace(registeredReposSummary)
	switch {
	case base == "":
		return summary
	case summary == "":
		return base
	default:
		return base + "\n\n" + summary
	}
}

// mergeAllowedDirs 合并外部配置附加目录与虚拟项目沙盒放行路径（含活跃挂载目标与 GitCommonDir），
// 规范化绝对路径并按首次出现顺序去重。
func mergeAllowedDirs(groups ...[]string) []string {
	seen := make(map[string]struct{})
	var out []string
	for _, list := range groups {
		for _, raw := range list {
			trimmed := strings.TrimSpace(raw)
			if trimmed == "" {
				continue
			}
			cleaned := filepath.Clean(trimmed)
			if abs, err := filepath.Abs(cleaned); err == nil {
				cleaned = abs
			}
			if _, exists := seen[cleaned]; exists {
				continue
			}
			seen[cleaned] = struct{}{}
			out = append(out, cleaned)
		}
	}
	return out
}

// ==============================
// 私有通用回合状态与有界尾部缓冲
// ==============================

type activeTurnState struct {
	id                     string             // 当前活跃回合 ID
	cancel                 context.CancelFunc // 取消当前回合 RPC 上下文的回调函数
	cancelCh               chan struct{}      // 向等待审批协程广播回合已取消的关闭通道
	interrupted            bool               // 标记该回合是否已收到中断或关闭取消请求
	sawContextWindowUpdate bool               // 标记本回合是否已收到引擎实时上下文水位更新（如 ACP UsageUpdate）
	sawCompactionUpdate    bool               // 标记本回合是否已收到结构化 compaction_update（避免旧 Notice 关键词二次触发）
	turnEmittedStepUsage   bool               // 标记本回合是否已逐单步上报过用量与上下文水位，防止轮末 result 重复累加或覆盖
	toolCallCount          int                // 本回合经历的工具调用次数，用于识别多步循环累计用量
	settledOnce            sync.Once          // 保证单个回合仅发出一份终态结算事件
	done                   chan struct{}      // 回合异步执行协程完成清理后关闭的信号通道
}

// tailBuffer 是线程安全的有界尾部缓冲区，仅保留最近写入的 maxBytes 字节，
// 用于在外部子进程握手失败或异常崩溃时提供浓缩 stderr 诊断上下文。
type tailBuffer struct {
	mu       sync.Mutex // 保护 buf 切片读写的互斥锁
	maxBytes int        // 允许保留的最大字节容量
	buf      []byte     // 当前保存的尾部字节内容
}

func newTailBuffer(maxBytes int) *tailBuffer {
	if maxBytes <= 0 {
		maxBytes = defaultStderrTailBytes
	}
	return &tailBuffer{maxBytes: maxBytes}
}

func (b *tailBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(p) >= b.maxBytes {
		b.buf = append(b.buf[:0], p[len(p)-b.maxBytes:]...)
		return len(p), nil
	}
	total := len(b.buf) + len(p)
	if total > b.maxBytes {
		drop := total - b.maxBytes
		copy(b.buf, b.buf[drop:])
		b.buf = b.buf[:len(b.buf)-drop]
	}
	b.buf = append(b.buf, p...)
	return len(p), nil
}

func (b *tailBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return string(b.buf)
}
