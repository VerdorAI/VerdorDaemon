package plugins_test

import (
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

// TestPluginsImportBoundary 静态扫描 VerdorDaemon/plugins/ 下全部非测试 .go 源码文件，
// 强制守卫内置插件公开契约与第三方库导入边界（spec/0005、spec/0010 §3.2、design/0078 §1 & §6.1）：
//  1. 严禁导入任何 internal/* 内部实现包；
//  2. 严禁导入 os/exec（杜绝绕过宿主执行外部 gh 或 git 子进程）；
//  3. 严禁导入 github.com/cli/cli/v2/...、github.com/cli/go-gh/v2 根包及
//     pkg/auth、pkg/config、pkg/repository、pkg/term、pkg/markdown、pkg/prompter；
//  4. github.com/cli/go-gh/v2/pkg/api 仅允许在 plugins/github/client.go 单文件内导入。
func TestPluginsImportBoundary(t *testing.T) {
	fset := token.NewFileSet()
	var (
		checkedFiles   int
		goGHAPIClients int
	)

	forbiddenGoGHSubpkgs := map[string]bool{
		"github.com/cli/go-gh/v2":                true,
		"github.com/cli/go-gh/v2/pkg/auth":       true,
		"github.com/cli/go-gh/v2/pkg/config":     true,
		"github.com/cli/go-gh/v2/pkg/repository": true,
		"github.com/cli/go-gh/v2/pkg/term":       true,
		"github.com/cli/go-gh/v2/pkg/markdown":   true,
		"github.com/cli/go-gh/v2/pkg/prompter":   true,
	}

	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		name := d.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if err != nil {
			t.Errorf("parse %s: %v", path, err)
			return nil
		}
		checkedFiles++
		normPath := filepath.ToSlash(path)

		for _, imp := range file.Imports {
			importPath := strings.Trim(imp.Path.Value, `"`)

			if strings.Contains(importPath, "/internal/") || strings.HasSuffix(importPath, "/internal") {
				t.Errorf("builtin plugin source %s illegally imports internal package %q", normPath, importPath)
			}
			if importPath == "os/exec" {
				t.Errorf("builtin plugin source %s illegally imports os/exec", normPath)
			}
			if importPath == "github.com/cli/cli/v2" || strings.HasPrefix(importPath, "github.com/cli/cli/v2/") {
				t.Errorf("builtin plugin source %s illegally imports heavy gh CLI package %q", normPath, importPath)
			}
			if forbiddenGoGHSubpkgs[importPath] {
				t.Errorf("builtin plugin source %s illegally imports forbidden go-gh package %q", normPath, importPath)
			}
			for banned := range forbiddenGoGHSubpkgs {
				if banned != "github.com/cli/go-gh/v2" && strings.HasPrefix(importPath, banned+"/") {
					t.Errorf("builtin plugin source %s illegally imports forbidden go-gh subpackage %q", normPath, importPath)
				}
			}
			if strings.HasPrefix(importPath, "github.com/cli/go-gh/v2/") {
				if importPath != "github.com/cli/go-gh/v2/pkg/api" {
					t.Errorf("builtin plugin source %s imports unapproved go-gh subpackage %q (only pkg/api allowed)", normPath, importPath)
				} else if normPath != "github/client.go" {
					t.Errorf("github.com/cli/go-gh/v2/pkg/api is only allowed in github/client.go, found in %s", normPath)
				} else {
					goGHAPIClients++
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk plugins directory: %v", err)
	}
	if checkedFiles == 0 {
		t.Fatal("expected non-test .go files under plugins/")
	}
	if goGHAPIClients != 1 {
		t.Fatalf("expected github/client.go to import github.com/cli/go-gh/v2/pkg/api once, got %d", goGHAPIClients)
	}
}
