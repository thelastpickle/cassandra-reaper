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
var guardedTrees = []string{"."}

// allowedRoots are the functions, as "file:func" with the file relative to the module root,
// that may build or read a logger without a name: the root logger, and this package's own
// implementation of names.
var allowedRoots = []string{
	"internal/config/logging.go:NewLogger",
	"internal/logging/logging.go:For",
	"internal/logging/logging.go:Named",
	"internal/logging/loggingtest/check.go:Install",
	"internal/logging/loggingtest/check.go:Capture",
}

// moduleRoot is the module root, seen from this package's directory.
const moduleRoot = "../.."

// stdlogFuncs are the log package functions that log through the standard logger.
var stdlogFuncs = []string{
	"Print", "Printf", "Println", "Fatal", "Fatalf", "Fatalln", "Panic", "Panicf", "Panicln",
}

// slogRecordFuncs are the log/slog package functions that log through the default logger.
var slogRecordFuncs = []string{
	"Debug", "Info", "Warn", "Error", "Log", "LogAttrs",
	"DebugContext", "InfoContext", "WarnContext", "ErrorContext",
}

func TestGuard_loggerNames(t *testing.T) {
	for _, tree := range guardedTrees {
		for _, f := range checkTree(t, filepath.Join(moduleRoot, tree), allowedRoots) {
			t.Error(f)
		}
	}
}

func TestGuard_findsViolations(t *testing.T) {
	got := checkTree(t, "testdata/guard", []string{"internal/logging/testdata/guard/allowed.go:root"})
	want := []string{
		"testdata/guard/allowed.go:9: slog.New builds a logger without a logger name; use logging.For",
		"testdata/guard/default.go:5: slog.Default() bypasses logging.For",
		"testdata/guard/level.go:5: slog.Warn logs without a logger name; use logging.For",
		"testdata/guard/new.go:5: slog.New builds a logger without a logger name; use logging.For",
		"testdata/guard/pkgvar.go:5: package-level logging.For resolves the default logger before main sets it",
		"testdata/guard/stdlog.go:9: log.Printf logs without a logger name; use logging.For",
		"testdata/guard/stdlog.go:10: log.Println logs without a logger name; use logging.For",
		"testdata/guard/sub/context.go:8: slog.ErrorContext logs without a logger name; use logging.For",
	}
	for i := range got {
		got[i] = filepath.ToSlash(got[i])
	}
	if !slices.Equal(got, want) {
		t.Errorf("checkTree findings:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// checkTree parses every non-test, hand-written .go file under root, outside testdata
// directories below root, and returns its findings as "file:line: reason", in file order.
// allowed holds "file:func" entries, the file relative to the module root, whose slog calls are
// not reported.
func checkTree(t *testing.T, root string, allowed []string) []string {
	t.Helper()
	absModule, err := filepath.Abs(moduleRoot)
	if err != nil {
		t.Fatal(err)
	}
	var findings []string
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if strings.HasSuffix(filepath.ToSlash(path), "mgmtapi/gen") || (path != root && d.Name() == "testdata") {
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
		abs, err := filepath.Abs(path)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(absModule, abs)
		if err != nil {
			return err
		}
		allowedFuncs := map[string]bool{}
		for _, a := range allowed {
			if file, fn, ok := strings.Cut(a, ":"); ok && file == filepath.ToSlash(rel) {
				allowedFuncs[fn] = true
			}
		}
		findings = append(findings, checkFile(fset, f, allowedFuncs)...)
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
	return findings
}

// importNames are the names file f uses for the package at path (one per import of it; "_"
// and "." imports left out), or none if f does not import it.
func importNames(f *ast.File, path string) []string {
	var names []string
	for _, imp := range f.Imports {
		p, err := strconv.Unquote(imp.Path.Value)
		if err != nil || p != path {
			continue
		}
		name := path[strings.LastIndex(path, "/")+1:]
		if imp.Name != nil {
			name = imp.Name.Name
		}
		if name != "_" && name != "." {
			names = append(names, name)
		}
	}
	return names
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

// checkFile returns the findings of f. Calls inside a function of allowedFuncs (by name) may use
// slog.Default and slog.New.
func checkFile(fset *token.FileSet, f *ast.File, allowedFuncs map[string]bool) []string {
	slogNames := importNames(f, "log/slog")
	stdlogNames := importNames(f, "log")
	loggingNames := importNames(f, "github.com/thelastpickle/cassandra-reaper/go/internal/logging")
	var findings []string
	report := func(n ast.Node, reason string) {
		pos := fset.Position(n.Pos())
		findings = append(findings, pos.Filename+":"+strconv.Itoa(pos.Line)+": "+reason)
	}
	for _, decl := range f.Decls {
		root := false
		if fd, ok := decl.(*ast.FuncDecl); ok {
			root = allowedFuncs[fd.Name.Name]
		}
		packageVar := false
		if gen, ok := decl.(*ast.GenDecl); ok && gen.Tok == token.VAR {
			packageVar = true
		}
		ast.Inspect(decl, func(n ast.Node) bool {
			pkg, fn := calledFunc(n)
			switch {
			case pkg == "":
			case slices.Contains(slogNames, pkg):
				switch {
				case fn == "Default" && !root:
					report(n, "slog.Default() bypasses logging.For")
				case fn == "New" && !root:
					report(n, "slog.New builds a logger without a logger name; use logging.For")
				case slices.Contains(slogRecordFuncs, fn):
					report(n, "slog."+fn+" logs without a logger name; use logging.For")
				}
			case slices.Contains(stdlogNames, pkg):
				if slices.Contains(stdlogFuncs, fn) {
					report(n, "log."+fn+" logs without a logger name; use logging.For")
				}
			case slices.Contains(loggingNames, pkg):
				if packageVar && fn == "For" {
					report(n, "package-level logging.For resolves the default logger before main sets it")
				}
			}
			return true
		})
	}
	return findings
}
