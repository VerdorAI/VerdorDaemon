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
// 强制保证内置插件严守公开契约边界，绝不导入任何 internal/* 内部实现包（design/0078）。
func TestPluginsImportBoundary(t *testing.T) {
	fset := token.NewFileSet()
	var checked int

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
		checked++
		for _, imp := range file.Imports {
			importPath := strings.Trim(imp.Path.Value, `"`)
			if strings.Contains(importPath, "/internal/") || strings.HasSuffix(importPath, "/internal") {
				t.Errorf("builtin plugin source %s illegally imports internal package %q", path, importPath)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk plugins directory: %v", err)
	}
	if checked == 0 {
		t.Fatal("expected at least one non-test .go file under plugins/")
	}
}
