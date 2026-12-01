// Package workspace implements workspace boundary validation, @mention file
// completion, Git status and isolated worktree management, SKILL.md discovery,
// and the WorkspaceService gRPC handler.
package workspace

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
)

var _ contracts.WorkspaceManager = (*Manager)(nil)

const (
	defaultMentionLimit = 50
	maxMentionLimit     = 500
	maxWalkDepth        = 12
	maxWalkEntries      = 20000
)

var skippedDirs = map[string]struct{}{
	".git":         {},
	"node_modules": {},
	"target":       {},
	"dist":         {},
	"build":        {},
	".next":        {},
	".nuxt":        {},
	"vendor":       {},
	".venv":        {},
	"venv":         {},
	"__pycache__":  {},
	".idea":        {},
	".vscode":      {},
	".gradle":      {},
	".cache":       {},
}

// Option configures workspace Manager behavior.
type Option func(*Manager)

// WithDaemonDir overrides ~/.zephyr/daemon used to discover user-level skills.
func WithDaemonDir(dir string) Option {
	return func(m *Manager) {
		m.daemonDir = strings.TrimSpace(dir)
	}
}

// Manager implements contracts.WorkspaceManager.
type Manager struct {
	daemonDir string
}

// NewManager creates a WorkspaceManager instance.
func NewManager(opts ...Option) *Manager {
	m := &Manager{}
	for _, opt := range opts {
		if opt != nil {
			opt(m)
		}
	}
	if m.daemonDir == "" {
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			m.daemonDir = filepath.Join(home, ".zephyr", "daemon")
		}
	}
	return m
}

// ValidateRoot verifies that workspaceRoot is an absolute existing directory
// and returns its symlink-resolved canonical path.
func (m *Manager) ValidateRoot(_ context.Context, workspaceRoot string) (string, error) {
	trimmed := strings.TrimSpace(workspaceRoot)
	if trimmed == "" {
		return "", fmt.Errorf("%w: workspace_root is required", contracts.ErrInvalidArgument)
	}
	if !filepath.IsAbs(trimmed) {
		return "", fmt.Errorf("%w: workspace_root %q must be an absolute path", contracts.ErrInvalidArgument, trimmed)
	}
	cleaned := filepath.Clean(trimmed)
	resolved, err := filepath.EvalSymlinks(cleaned)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("%w: workspace_root %q does not exist", contracts.ErrNotFound, cleaned)
		}
		return "", fmt.Errorf("%w: resolve workspace_root %q: %v", contracts.ErrInvalidArgument, cleaned, err)
	}
	info, err := os.Stat(resolved)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("%w: workspace_root %q does not exist", contracts.ErrNotFound, resolved)
		}
		return "", fmt.Errorf("stat workspace_root %q: %w", resolved, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("%w: workspace_root %q is not a directory", contracts.ErrInvalidArgument, resolved)
	}
	return resolved, nil
}

// CompleteMention walks visible workspace files with depth/count guards and
// returns ranked @mention candidates matching query.
func (m *Manager) CompleteMention(ctx context.Context, workspaceRoot, query string, limit uint32) ([]*corev1.MentionCandidate, error) {
	root, err := m.ValidateRoot(ctx, workspaceRoot)
	if err != nil {
		return nil, err
	}

	if limit == 0 {
		limit = defaultMentionLimit
	} else if limit > maxMentionLimit {
		limit = maxMentionLimit
	}

	normQuery := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(query), "@"))
	var (
		candidates []*corev1.MentionCandidate
		scanned    int
	)

	walkErr := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			// Skip unreadable entries rather than aborting the whole completion.
			return nil
		}
		if path == root {
			return nil
		}

		rel, relErr := filepath.Rel(root, path)
		if relErr != nil {
			return nil
		}
		slashRel := filepath.ToSlash(rel)
		depth := strings.Count(slashRel, "/") + 1

		name := d.Name()
		if d.IsDir() {
			if _, skip := skippedDirs[name]; skip {
				return filepath.SkipDir
			}
			if depth > maxWalkDepth {
				return filepath.SkipDir
			}
		} else if depth > maxWalkDepth {
			return nil
		}

		scanned++
		if scanned > maxWalkEntries {
			return fs.SkipAll
		}

		score, matched := scoreMentionPath(slashRel, name, normQuery, d.IsDir())
		if !matched {
			return nil
		}

		kind := "file"
		if d.IsDir() {
			kind = "dir"
		}
		candidates = append(candidates, &corev1.MentionCandidate{
			Path:  slashRel,
			Kind:  kind,
			Label: name,
			Score: score,
		})
		return nil
	})
	if walkErr != nil && !errors.Is(walkErr, fs.SkipAll) {
		return nil, walkErr
	}

	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].Score != candidates[j].Score {
			return candidates[i].Score > candidates[j].Score
		}
		if len(candidates[i].Path) != len(candidates[j].Path) {
			return len(candidates[i].Path) < len(candidates[j].Path)
		}
		return candidates[i].Path < candidates[j].Path
	})

	if uint32(len(candidates)) > limit {
		candidates = candidates[:limit]
	}
	return candidates, nil
}

func scoreMentionPath(slashRel, baseName, normQuery string, isDir bool) (float64, bool) {
	if normQuery == "" {
		depth := strings.Count(slashRel, "/")
		score := 100.0 - float64(depth*5)
		if isDir {
			score -= 2.0
		}
		if score < 1.0 {
			score = 1.0
		}
		return score, true
	}

	lowRel := strings.ToLower(slashRel)
	lowBase := strings.ToLower(baseName)

	switch {
	case lowBase == normQuery || lowRel == normQuery:
		return 100.0, true
	case strings.HasPrefix(lowBase, normQuery):
		return 90.0 - float64(len(lowBase)-len(normQuery))*0.05, true
	case strings.HasPrefix(lowRel, normQuery):
		return 82.0 - float64(len(lowRel)-len(normQuery))*0.02, true
	case strings.Contains(lowBase, normQuery):
		return 72.0 - float64(strings.Index(lowBase, normQuery))*0.1, true
	case strings.Contains(lowRel, normQuery):
		return 60.0 - float64(strings.Index(lowRel, normQuery))*0.05, true
	default:
		if s, ok := fuzzySubsequenceScore(lowRel, normQuery); ok {
			return s, true
		}
		return 0, false
	}
}

func fuzzySubsequenceScore(text, pattern string) (float64, bool) {
	ti := 0
	consecutive := 0
	maxConsecutive := 0
	firstMatch := -1
	for pi := 0; pi < len(pattern); pi++ {
		found := false
		for ti < len(text) {
			if text[ti] == pattern[pi] {
				if firstMatch == -1 {
					firstMatch = ti
				}
				consecutive++
				if consecutive > maxConsecutive {
					maxConsecutive = consecutive
				}
				ti++
				found = true
				break
			}
			consecutive = 0
			ti++
		}
		if !found {
			return 0, false
		}
	}
	score := 35.0 + float64(maxConsecutive)*2.5 - float64(firstMatch)*0.1 - float64(len(text)-len(pattern))*0.05
	if score < 5.0 {
		score = 5.0
	}
	if score > 55.0 {
		score = 55.0
	}
	return score, true
}

// ListSkills scans user-level (~/.zephyr/daemon/skills/) and project-level
// (<workspace>/.zephyr/skills/) directories for SKILL.md definitions.
func (m *Manager) ListSkills(ctx context.Context, workspaceRoot string) ([]*corev1.SkillInfo, error) {
	var skills []*corev1.SkillInfo

	if m.daemonDir != "" {
		userSkillsDir := filepath.Join(m.daemonDir, "skills")
		userSkills, err := scanSkillsDir(ctx, userSkillsDir, "user")
		if err != nil {
			return nil, err
		}
		skills = append(skills, userSkills...)
	}

	if strings.TrimSpace(workspaceRoot) != "" {
		root, err := m.ValidateRoot(ctx, workspaceRoot)
		if err != nil {
			return nil, err
		}
		projectSkillsDir := filepath.Join(root, ".zephyr", "skills")
		projectSkills, err := scanSkillsDir(ctx, projectSkillsDir, "project")
		if err != nil {
			return nil, err
		}
		skills = append(skills, projectSkills...)
	}

	sort.Slice(skills, func(i, j int) bool {
		if skills[i].Scope != skills[j].Scope {
			// Show project skills before user skills.
			return skills[i].Scope < skills[j].Scope
		}
		if skills[i].Name != skills[j].Name {
			return skills[i].Name < skills[j].Name
		}
		return skills[i].Path < skills[j].Path
	})

	return skills, nil
}

func scanSkillsDir(ctx context.Context, baseDir, scope string) ([]*corev1.SkillInfo, error) {
	info, err := os.Stat(baseDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("stat skills dir %s: %w", baseDir, err)
	}
	if !info.IsDir() {
		return nil, nil
	}

	var skills []*corev1.SkillInfo
	walkErr := filepath.WalkDir(baseDir, func(path string, d fs.DirEntry, err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			return nil
		}
		if d.IsDir() {
			rel, rerr := filepath.Rel(baseDir, path)
			if rerr == nil && rel != "." && strings.Count(filepath.ToSlash(rel), "/") >= 3 {
				return filepath.SkipDir
			}
			return nil
		}
		if d.Name() != "SKILL.md" {
			return nil
		}
		skill, parseErr := parseSkillFile(path, scope)
		if parseErr != nil {
			return nil
		}
		skills = append(skills, skill)
		return nil
	})
	if walkErr != nil {
		return nil, walkErr
	}
	return skills, nil
}

func parseSkillFile(path, scope string) (*corev1.SkillInfo, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	name, desc := parseSkillFrontmatter(string(data))
	if name == "" {
		name = filepath.Base(filepath.Dir(path))
	}
	return &corev1.SkillInfo{
		Name:        name,
		Description: desc,
		Scope:       scope,
		Path:        path,
	}, nil
}

func parseSkillFrontmatter(content string) (name, description string) {
	scanner := bufio.NewScanner(strings.NewReader(content))
	if !scanner.Scan() {
		return "", ""
	}
	firstLine := strings.TrimSpace(scanner.Text())
	if firstLine != "---" {
		return "", ""
	}

	var (
		inBlockKey string
		blockLines []string
	)
	flushBlock := func() {
		if inBlockKey == "" {
			return
		}
		joined := strings.TrimSpace(strings.Join(blockLines, " "))
		switch inBlockKey {
		case "name":
			name = joined
		case "description":
			description = joined
		}
		inBlockKey = ""
		blockLines = nil
	}

	for scanner.Scan() {
		line := scanner.Text()
		trimmed := strings.TrimSpace(line)
		if trimmed == "---" || trimmed == "..." {
			flushBlock()
			break
		}
		if inBlockKey != "" {
			if strings.HasPrefix(line, " ") || strings.HasPrefix(line, "\t") || trimmed == "" {
				if trimmed != "" {
					blockLines = append(blockLines, trimmed)
				}
				continue
			}
			flushBlock()
		}

		idx := strings.Index(line, ":")
		if idx <= 0 {
			continue
		}
		key := strings.TrimSpace(line[:idx])
		val := strings.TrimSpace(line[idx+1:])
		if val == "|" || val == ">" || val == "|-" || val == ">-" {
			if key == "name" || key == "description" {
				inBlockKey = key
				blockLines = nil
			}
			continue
		}
		val = unquoteYAMLValue(val)
		switch key {
		case "name":
			name = val
		case "description":
			description = val
		}
	}
	flushBlock()
	return name, description
}

func unquoteYAMLValue(v string) string {
	if len(v) >= 2 {
		if (v[0] == '"' && v[len(v)-1] == '"') || (v[0] == '\'' && v[len(v)-1] == '\'') {
			return v[1 : len(v)-1]
		}
	}
	return v
}
