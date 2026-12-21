// Command covergate splits a Go coverage profile into code we own and generated code,
// reports both, and fails when owned coverage drops below a floor.
//
// A source file is generated when it holds a line in Go's standard form,
// "// Code generated ... DO NOT EDIT.", anywhere in the file.
package main

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

// generatedMarker is Go's convention for generated files (see `go help generate`).
var generatedMarker = regexp.MustCompile(`^// Code generated .* DO NOT EDIT\.$`)

// Summary holds statement counts for owned and generated code.
type Summary struct{ OwnedStmts, OwnedCovered, GenStmts, GenCovered int }

// IsGeneratedFile reports whether the file at path carries the generated-code marker.
func IsGeneratedFile(path string) (bool, error) {
	f, err := os.Open(path) //nolint:gosec // G304: a source file of the profile, on the developer's machine or in CI
	if err != nil {
		return false, err
	}
	defer f.Close() //nolint:errcheck // opened for reading: nothing to flush
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for sc.Scan() {
		if generatedMarker.MatchString(strings.TrimSuffix(sc.Text(), "\r")) {
			return true, nil
		}
	}
	if err := sc.Err(); err != nil {
		return false, fmt.Errorf("reading %s: %w", path, err)
	}
	return false, nil
}

// Percent returns covered/total as a percentage rounded down to one decimal,
// so a value just under a floor never prints as the floor. An empty total is 100%.
func Percent(covered, total int) float64 {
	if total == 0 {
		return 100
	}
	return float64(covered*1000/total) / 10
}

// block is one unique profile block (file and position), merged across duplicate listings.
type block struct {
	key       string // "<importpath>/<file>.go:<pos>"
	stmts     int
	count     int
	generated bool
}

// Analyze reads a coverage profile and splits its blocks into owned and generated code.
// root is the module root (holding go.mod); isGenerated is called with each source file's
// path relative to root. A block listed more than once counts once, as covered if any
// listing has a count above zero. The returned lines are the owned-only profile,
// starting with the original mode line.
func Analyze(profile io.Reader, root string, isGenerated func(relPath string) (bool, error)) (Summary, []string, error) {
	module, err := modulePath(root)
	if err != nil {
		return Summary{}, nil, err
	}
	prefix := module + "/"

	sc := bufio.NewScanner(profile)
	if !sc.Scan() || !strings.HasPrefix(sc.Text(), "mode: ") {
		if err := sc.Err(); err != nil {
			return Summary{}, nil, fmt.Errorf("reading profile: %w", err)
		}
		return Summary{}, nil, fmt.Errorf("profile does not start with a \"mode:\" line")
	}
	mode := sc.Text()

	var order []*block
	blocks := map[string]*block{}
	fileKind := map[string]bool{}
	for lineNo := 2; sc.Scan(); lineNo++ {
		line := sc.Text()
		if strings.TrimSpace(line) == "" {
			continue
		}
		key, stmts, count, err := parseLine(line)
		if err != nil {
			return Summary{}, nil, fmt.Errorf("profile line %d %q: %w", lineNo, line, err)
		}
		if b, ok := blocks[key]; ok {
			b.count = max(b.count, count)
			continue
		}
		file := key[:strings.LastIndex(key, ":")]
		rel, ok := strings.CutPrefix(file, prefix)
		if !ok {
			return Summary{}, nil, fmt.Errorf("profile line %d: %s is outside module %s", lineNo, file, module)
		}
		gen, seen := fileKind[rel]
		if !seen {
			if gen, err = isGenerated(rel); err != nil {
				return Summary{}, nil, err
			}
			fileKind[rel] = gen
		}
		b := &block{key: key, stmts: stmts, count: count, generated: gen}
		blocks[key] = b
		order = append(order, b)
	}
	if err := sc.Err(); err != nil {
		return Summary{}, nil, fmt.Errorf("reading profile: %w", err)
	}

	var sum Summary
	owned := []string{mode}
	for _, b := range order {
		covered := 0
		if b.count > 0 {
			covered = b.stmts
		}
		if b.generated {
			sum.GenStmts += b.stmts
			sum.GenCovered += covered
			continue
		}
		sum.OwnedStmts += b.stmts
		sum.OwnedCovered += covered
		owned = append(owned, fmt.Sprintf("%s %d %d", b.key, b.stmts, b.count))
	}
	return sum, owned, nil
}

// parseLine splits "<file>:<pos> <stmts> <count>".
func parseLine(line string) (key string, stmts, count int, err error) {
	fields := strings.Fields(line)
	if len(fields) != 3 || !strings.Contains(fields[0], ".go:") {
		return "", 0, 0, fmt.Errorf("want \"<file>.go:<pos> <stmts> <count>\"")
	}
	if stmts, err = strconv.Atoi(fields[1]); err != nil {
		return "", 0, 0, fmt.Errorf("statement count: %w", err)
	}
	if count, err = strconv.Atoi(fields[2]); err != nil {
		return "", 0, 0, fmt.Errorf("hit count: %w", err)
	}
	return fields[0], stmts, count, nil
}

// modulePath reads the module line of root/go.mod.
func modulePath(root string) (string, error) {
	path := filepath.Join(root, "go.mod")
	data, err := os.ReadFile(path) //nolint:gosec // G304: go.mod under the -root flag
	if err != nil {
		return "", err
	}
	for _, line := range strings.Split(string(data), "\n") {
		if rest, ok := strings.CutPrefix(strings.TrimSpace(line), "module "); ok {
			return strings.Trim(strings.TrimSpace(rest), `"`), nil
		}
	}
	return "", fmt.Errorf("%s has no module line", path)
}
