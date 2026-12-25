package harness

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

func TestHarness_E2EBoundary(t *testing.T) {
	t.Parallel()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("cannot locate end-to-end sources")
	}
	root := filepath.Join(filepath.Dir(file), "..", "..")
	err := filepath.WalkDir(root, func(file string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() && entry.Name() == "internal" {
			return filepath.SkipDir
		}
		if entry.IsDir() || !strings.HasSuffix(file, ".go") {
			return nil
		}
		assertSuiteBoundary(t, root, file)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func assertSuiteBoundary(t *testing.T, root, file string) {
	t.Helper()
	rel, err := filepath.Rel(root, file)
	if err != nil {
		t.Fatal(err)
	}
	name := filepath.ToSlash(rel)
	set := token.NewFileSet()
	source, err := parser.ParseFile(set, file, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	checkSuiteImports(t, name, source.Imports)
	ast.Inspect(source, func(node ast.Node) bool {
		switch n := node.(type) {
		case *ast.SelectorExpr:
			switch n.Sel.Name {
			case "Write", "Files", "TempDir", "Chdir", "Setenv":
				t.Errorf("%s: the materializer owns fixture state", set.Position(n.Pos()))
			}
		case *ast.BasicLit:
			if n.Kind == token.STRING {
				value, _ := strconv.Unquote(n.Value)
				if strings.Contains(value, "apiVersion:") || strings.Contains(value, `"apiVersion"`) ||
					strings.Contains(value, "{{") {
					t.Errorf("%s: supply typed inputs through the repository model", set.Position(n.Pos()))
				}
			}
		}
		return true
	})
}

func checkSuiteImports(t *testing.T, name string, imports []*ast.ImportSpec) {
	t.Helper()
	const (
		path      = "github.com/home-operations/flate/test/e2e/internal/"
		harness   = path + "harness"
		generator = path + "fluxgen"
	)
	packages := map[string]bool{}
	for _, spec := range imports {
		imported, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			t.Fatal(err)
		}
		packages[imported] = true
		first, _, _ := strings.Cut(imported, "/")
		external := strings.Contains(first, ".") && imported != harness && imported != generator
		stateful := first == "os" || first == "net" || imported == "io/fs" || imported == "syscall" ||
			imported == "unsafe"
		if external || stateful || spec.Name != nil && (spec.Name.Name == "." || spec.Name.Name == "_") {
			t.Errorf("%s: keep execution and filesystem access inside the harness: %s", name, imported)
		}
	}
	if !packages[harness] || !packages[generator] {
		t.Errorf("%s: run generated plans through the shared harness", name)
	}
}
