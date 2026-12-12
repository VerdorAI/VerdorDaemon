package project

import (
	"io"
	"os"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

const readmeLimit = 4096

// repoReadme 仅打开登记根下固定名称的普通文件，拒绝链接与打开前后文件替换。
func repoReadme(path string) string {
	dir, err := os.Lstat(path)
	if err != nil || !dir.IsDir() {
		return ""
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return ""
	}
	defer root.Close()
	actual, err := root.Stat(".")
	if err != nil || !os.SameFile(dir, actual) {
		return ""
	}
	const name = "README.md"
	before, err := root.Lstat(name)
	if err != nil || !before.Mode().IsRegular() {
		return ""
	}
	f, err := root.Open(name)
	if err != nil {
		return ""
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || !os.SameFile(before, info) {
		return ""
	}
	data, err := io.ReadAll(io.LimitReader(f, readmeLimit))
	if err != nil {
		return ""
	}
	if info.Size() > readmeLimit {
		// 不发送截断的半行（可能是密钥或跨边界 UTF-8 字符）。
		end := strings.LastIndexByte(string(data), '\n')
		if end < 0 {
			return ""
		}
		data = data[:end]
	}
	return cleanReadme(string(data))
}

var (
	sensitiveReadme = regexp.MustCompile(`(?i)(private[ _-]?key|api[ _-]?key|access[ _-]?key|secret|token|password|passwd|authorization|bearer|密钥|密码|令牌|sk-|gh[pousr]_|github_pat_|AKIA|AIza|xox[baprs]-|[a-z0-9_+=-]{32,})`)
	readmeLink      = regexp.MustCompile(`!?\[([^][\n]*)\]\([^()\n]*\)`)
	readmeReference = regexp.MustCompile(`^\[[^]]+\]:`)
)

// cleanReadme 只保留可审查的正文行；疑似凭据使整次生成失效。
func cleanReadme(raw string) string {
	if !utf8.ValidString(raw) || sensitiveReadme.MatchString(raw) || strings.ContainsFunc(raw, func(r rune) bool {
		return (unicode.IsControl(r) && r != '\n' && r != '\r' && r != '\t') || unicode.In(r, unicode.Cf, unicode.Zl, unicode.Zp)
	}) {
		return ""
	}
	var lines []string
	var fence string
	for _, line := range strings.Split(raw, "\n") {
		text := strings.TrimSpace(line)
		if fence != "" {
			if strings.HasPrefix(text, fence) && strings.Trim(text, fence[:1]) == "" {
				fence = ""
			}
			continue
		}
		if strings.HasPrefix(text, "```") || strings.HasPrefix(text, "~~~") {
			fence = text[:len(text)-len(strings.TrimLeft(text, text[:1]))]
			continue
		}
		if text == "" || strings.HasPrefix(text, "#") || strings.HasPrefix(line, "    ") || strings.HasPrefix(line, "\t") || readmeReference.MatchString(text) {
			continue
		}
		text = readmeLink.ReplaceAllString(text, "$1")
		if strings.ContainsAny(text, "/\\`<>[]") || strings.Contains(text, "://") || !strings.ContainsFunc(text, unicode.IsLetter) {
			continue
		}
		lines = append(lines, text)
	}
	return strings.Join(lines, "\n")
}
