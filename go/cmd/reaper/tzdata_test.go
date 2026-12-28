package main

import (
	"go/parser"
	"go/token"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// The image (UBI micro) ships no /usr/share/zoneinfo, so the binary embeds the zone data
// (time/tzdata, CFG-15): a zone ID in a logFormat's %d or in an appender's timeZone loads.
func TestZoneData_embedded(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	embedded := false
	for _, f := range files {
		ast, err := parser.ParseFile(token.NewFileSet(), f, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		for _, imp := range ast.Imports {
			if p, _ := strconv.Unquote(imp.Path.Value); p == "time/tzdata" && !strings.HasSuffix(f, "_test.go") {
				embedded = true
			}
		}
	}
	if !embedded {
		t.Error(`no production file of package main imports _ "time/tzdata"`)
	}
	t.Setenv("ZONEINFO", t.TempDir())
	if _, err := time.LoadLocation("Europe/Paris"); err != nil {
		t.Errorf("LoadLocation(Europe/Paris) with an empty ZONEINFO: %v", err)
	}
}
