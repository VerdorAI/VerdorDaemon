package config

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"unicode/utf8"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
)

// ==============================
// 导出全局指令解析入口
// ==============================

// ResolveGlobalInstruction 严格遵循 design/0002 优先级解析用户级全局指令文件：
//
//  1. ~/.zephyr/daemon/AGENTS.md
//  2. ~/.claude/CLAUDE.md
//  3. ~/.agents/AGENTS.md
//
// 仅当 os.Lstat 确认当前候选路径不存在（os.ErrNotExist）时才继续尝试下一候选；
// 悬空或循环符号链接、目录、权限错误、I/O 错误或无效 UTF-8 编码均立即返回包装了
// [contracts.ErrInstructionLoad] 的错误，且错误文本中绝不泄漏指令正文内容。
// 若已存在文件为空或仅含空白字符，视作显式指定的空全局指令，不会向后回退。
// 若三个候选路径均不存在，则返回 Source 为 INSTRUCTION_SOURCE_NONE 的空快照。
func ResolveGlobalInstruction(paths contracts.Paths) (*contracts.InstructionSnapshot, error) {
	candidates := []instructionCandidate{
		{
			source: corev1.InstructionSource_INSTRUCTION_SOURCE_ZEPHYR,
			path:   paths.AgentsFile,
		},
		{
			source: corev1.InstructionSource_INSTRUCTION_SOURCE_CLAUDE,
			path:   filepath.Join(paths.HomeDir, ".claude", "CLAUDE.md"),
		},
		{
			source: corev1.InstructionSource_INSTRUCTION_SOURCE_AGENTS,
			path:   filepath.Join(paths.HomeDir, ".agents", "AGENTS.md"),
		},
	}

	for _, cand := range candidates {
		linfo, lerr := os.Lstat(cand.path)
		if lerr != nil {
			if errors.Is(lerr, os.ErrNotExist) {
				// 确认候选路径不存在，继续按优先级查找下一候选。
				continue
			}
			// 父目录权限不足、循环符号链接（ELOOP）或非目录组件等错误必须显式报错。
			return nil, fmt.Errorf("%w: %s: %v", contracts.ErrInstructionLoad, cand.path, lerr)
		}

		// 若候选路径为符号链接，os.Stat 必须成功解析至可读常规文件；
		// 悬空链接或循环链接属于配置错误而非路径缺失。
		info := linfo
		if linfo.Mode()&os.ModeSymlink != 0 {
			sinfo, serr := os.Stat(cand.path)
			if serr != nil {
				return nil, fmt.Errorf("%w: %s (invalid symlink): %v", contracts.ErrInstructionLoad, cand.path, serr)
			}
			info = sinfo
		}

		if info.IsDir() {
			return nil, fmt.Errorf("%w: %s is a directory, expected regular file", contracts.ErrInstructionLoad, cand.path)
		}
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("%w: %s is not a regular file", contracts.ErrInstructionLoad, cand.path)
		}

		data, rerr := os.ReadFile(cand.path)
		if rerr != nil {
			return nil, fmt.Errorf("%w: %s: %v", contracts.ErrInstructionLoad, cand.path, rerr)
		}
		if !utf8.Valid(data) {
			return nil, fmt.Errorf("%w: %s contains invalid UTF-8 bytes", contracts.ErrInstructionLoad, cand.path)
		}

		sum := sha256.Sum256(data)
		return &contracts.InstructionSnapshot{
			Source:   cand.source,
			Path:     cand.path,
			Content:  string(data),
			SHA256:   hex.EncodeToString(sum[:]),
			ByteSize: uint64(len(data)),
		}, nil
	}

	return &contracts.InstructionSnapshot{
		Source: corev1.InstructionSource_INSTRUCTION_SOURCE_NONE,
	}, nil
}

// ==============================
// 私有全局指令候选定义
// ==============================

// instructionCandidate 描述单个全局指令候选来源及路径。
type instructionCandidate struct {
	source corev1.InstructionSource // 对应的指令来源枚举值
	path   string                   // 待探测的指令文件绝对路径
}
