package logging

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// guardedTrees are the directories, relative to the module root, whose log calls must all carry
// a logger name.
var guardedTrees = []string{"internal/service", "internal/management", "internal/storage"}

// moduleRoot is the module root, seen from this package's directory.
const moduleRoot = "../.."

// slogRecordFuncs are the log/slog package functions that log through the default logger.
var slogRecordFuncs = []string{
	"Debug", "Info", "Warn", "Error", "Log", "LogAttrs",
	"DebugContext", "InfoContext", "WarnContext", "ErrorContext",
}

func TestGuard_loggerNames(t *testing.T) {
	for _, tree := range guardedTrees {
		for _, f := range checkTree(t, filepath.Join(moduleRoot, tree)) {
			t.Error(f)
		}
	}
}

func TestGuard_findsViolations(t *testing.T) {
	got := checkTree(t, "testdata/guard")
	want := []string{
		"testdata/guard/default.go:5: slog.Default() bypasses logging.For",
		"testdata/guard/level.go:5: slog.Warn logs without a logger name; use logging.For",
		"testdata/guard/new.go:5: slog.New builds a logger without a logger name; use logging.For",
		"testdata/guard/pkgvar.go:5: package-level logging.For resolves the default logger before main sets it",
		"testdata/guard/sub/context.go:8: slog.ErrorContext logs without a logger name; use logging.For",
	}
	for i := range got {
		got[i] = filepath.ToSlash(got[i])
	}
	if !slices.Equal(got, want) {
		t.Errorf("checkTree findings:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// checkTree parses every non-test, hand-written .go file under root and returns its findings as
// "file:line: reason", in file order.
func checkTree(t *testing.T, root string) []string {
	t.Helper()
	var findings []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if strings.HasSuffix(filepath.ToSlash(path), "mgmtapi/gen") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, path, nil, parser.ParseComments|parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		if ast.IsGenerated(f) {
			return nil
		}
		findings = append(findings, checkFile(fset, f)...)
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
	return findings
}

// importName is the name file f uses for the package at path, or "" if f does not import it.
func importName(f *ast.File, path string) string {
	for _, imp := range f.Imports {
		p, err := strconv.Unquote(imp.Path.Value)
		if err != nil || p != path {
			continue
		}
		if imp.Name != nil {
			return imp.Name.Name
		}
		return path[strings.LastIndex(path, "/")+1:]
	}
	return ""
}

// calledFunc returns the package name and function of a call pkg.Func(...), or "", "".
func calledFunc(n ast.Node) (pkg, fn string) {
	call, ok := n.(*ast.CallExpr)
	if !ok {
		return "", ""
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return "", ""
	}
	id, ok := sel.X.(*ast.Ident)
	if !ok {
		return "", ""
	}
	return id.Name, sel.Sel.Name
}

func checkFile(fset *token.FileSet, f *ast.File) []string {
	slogName := importName(f, "log/slog")
	loggingName := importName(f, "github.com/thelastpickle/cassandra-reaper/go/internal/logging")
	var findings []string
	report := func(n ast.Node, reason string) {
		pos := fset.Position(n.Pos())
		findings = append(findings, pos.Filename+":"+strconv.Itoa(pos.Line)+": "+reason)
	}
	if slogName != "" && slogName != "_" {
		ast.Inspect(f, func(n ast.Node) bool {
			pkg, fn := calledFunc(n)
			if pkg != slogName {
				return true
			}
			switch {
			case fn == "Default":
				report(n, "slog.Default() bypasses logging.For")
			case fn == "New":
				report(n, "slog.New builds a logger without a logger name; use logging.For")
			case slices.Contains(slogRecordFuncs, fn):
				report(n, "slog."+fn+" logs without a logger name; use logging.For")
			}
			return true
		})
	}
	if loggingName != "" && loggingName != "_" {
		for _, decl := range f.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok || gen.Tok != token.VAR {
				continue
			}
			ast.Inspect(gen, func(n ast.Node) bool {
				if pkg, fn := calledFunc(n); pkg == loggingName && fn == "For" {
					report(n, "package-level logging.For resolves the default logger before main sets it")
				}
				return true
			})
		}
	}
	return findings
}
