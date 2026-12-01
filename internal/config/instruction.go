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

type instructionCandidate struct {
	source corev1.InstructionSource
	path   string
}

// ResolveGlobalInstruction resolves the user-level global instruction file
// strictly following design/0002 priority:
//  1. ~/.zephyr/daemon/AGENTS.md
//  2. ~/.claude/CLAUDE.md
//  3. ~/.agents/AGENTS.md
//
// It only falls back to the next candidate when Lstat confirms the current
// candidate does not exist (ENOENT). Dangling/cyclic symlinks, directories,
// permission errors, I/O errors, or invalid UTF-8 fail immediately without
// falling back and without leaking file body content in error strings.
// An existing empty or whitespace-only file is treated as an explicit empty
// global instruction and does not fall back.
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
				// Confirmed absent; proceed to next fallback candidate.
				continue
			}
			// Parent permission error, ELOOP, ENOTDIR, or other stat error must fail loudly.
			return nil, fmt.Errorf("%w: %s: %v", contracts.ErrInstructionLoad, cand.path, lerr)
		}

		// If the candidate itself is a symlink, Stat must resolve cleanly to a readable regular file.
		// A dangling symlink (Stat -> ENOENT) or cyclic symlink (ELOOP) is a configuration error, NOT absent.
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
