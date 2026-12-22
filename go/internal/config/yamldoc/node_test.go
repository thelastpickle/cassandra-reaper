package yamldoc

import (
	"errors"
	"strings"
	"testing"
)

func mustParse(t *testing.T, src string) *Node {
	t.Helper()
	root, err := Parse([]byte(src))
	if err != nil {
		t.Fatalf("Parse(%q): %v", src, err)
	}
	return root
}

func parseErr(t *testing.T, src string) *PathError {
	t.Helper()
	_, err := Parse([]byte(src))
	if err == nil {
		t.Fatalf("Parse(%q): no error", src)
	}
	var pe *PathError
	if !errors.As(err, &pe) {
		t.Fatalf("Parse(%q): %T is not a *PathError", src, err)
	}
	return pe
}

func TestParse_paths(t *testing.T) {
	root := mustParse(t, "server:\n  applicationConnectors:\n    - type: http\n      port: 8080\nlogging:\n  loggers:\n    io.cassandrareaper: DEBUG\n")
	if root.Path != "" || root.Kind != KindMapping || root.Line != 1 {
		t.Errorf("root = %+v", root)
	}
	conns := root.Get("server").Get("applicationConnectors")
	if conns.Kind != KindSequence || conns.Path != "server.applicationConnectors" {
		t.Fatalf("connectors = %+v", conns)
	}
	item := conns.Items()[0]
	if item.Path != "server.applicationConnectors.[0]" || item.Line != 3 {
		t.Errorf("item = %+v", item)
	}
	port := item.Get("port")
	if port.Path != "server.applicationConnectors.[0].port" || port.Line != 4 || port.Value != "8080" || port.Kind != KindScalar {
		t.Errorf("port = %+v", port)
	}
	logger := root.Get("logging").Get("loggers").Get("io.cassandrareaper")
	if logger.Path != "logging.loggers.io.cassandrareaper" || logger.Value != "DEBUG" {
		t.Errorf("logger = %+v", logger)
	}
}

func TestParse_nullForms(t *testing.T) {
	root := mustParse(t, "a: ~\nb: null\nc: Null\nd: NULL\ne:\nf: ''\ng: \"null\"\nh: nULL\ni: !!null x\n")
	for _, k := range []string{"a", "b", "c", "d", "e", "i"} {
		if n := root.Get(k); n.Kind != KindNull || !n.IsAbsent() {
			t.Errorf("%s = %+v, want null", k, n)
		}
	}
	for _, k := range []string{"f", "g"} {
		if n := root.Get(k); n.Kind != KindScalar || !n.Quoted || n.IsAbsent() {
			t.Errorf("%s = %+v, want a quoted scalar", k, n)
		}
	}
	if n := root.Get("h"); n.Kind != KindScalar || n.Quoted || n.Value != "nULL" {
		t.Errorf("h = %+v, want plain scalar nULL", n)
	}
	var missing *Node
	if !missing.IsAbsent() || root.Get("zz") != nil {
		t.Error("a missing key must be absent")
	}
}

func TestParse_roots(t *testing.T) {
	for _, src := range []string{"", "# nothing\n", "~\n", "---\n", "---\n---\na: 1\n", "- a\n", "hello\n", "a: [\n"} {
		if pe := parseErr(t, src); pe.Path != "" {
			t.Errorf("Parse(%q): path %q, want root", src, pe.Path)
		}
	}
	if root := mustParse(t, "{}\n"); root.Kind != KindMapping || len(root.Entries()) != 0 {
		t.Errorf("{} = %+v", root)
	}
	// Only the first document is read, as Jackson does, even when a later one is malformed.
	root := mustParse(t, "a: 1\n---\nb: [\n")
	if root.Get("a").Value != "1" || root.Get("b") != nil {
		t.Errorf("two documents: %+v", root.Entries())
	}
	if root := mustParse(t, "---\na: 1\n...\n"); root.Get("a").Value != "1" {
		t.Errorf("markers: %+v", root.Entries())
	}
	if root := mustParse(t, "\ufeffa: 1\n"); root.Get("a").Value != "1" {
		t.Errorf("BOM: %+v", root.Entries())
	}
	if pe := parseErr(t, ""); !strings.Contains(pe.Error(), "empty") {
		t.Errorf("empty: %v", pe)
	}
}

func TestParse_duplicateKey(t *testing.T) {
	root := mustParse(t, "a: 1\nb: 2\na: 3\n")
	entries := root.Entries()
	if len(entries) != 2 || entries[0].Key != "a" || entries[0].Node.Value != "3" || entries[1].Key != "b" {
		t.Errorf("entries = %+v", entries)
	}
	if n := root.Get("a"); n.Value != "3" || n.Line != 3 || n.Path != "a" {
		t.Errorf("a = %+v", n)
	}
}

// Jackson's YAML parser resolves neither aliases nor merge keys: an alias reads as a string
// holding the anchor's name, and << is an ordinary key.
func TestParse_aliasesAndMerge(t *testing.T) {
	root := mustParse(t, "base: &b {x: 1, y: 2}\nuse:\n  <<: *b\n  y: 3\nlist: [&s v, *s]\nother: *b\n")
	use := root.Get("use")
	if keys := keysOf(use); strings.Join(keys, ",") != "<<,y" {
		t.Errorf("use keys = %v", keys)
	}
	merge := use.Get("<<")
	if merge.Kind != KindScalar || merge.Value != "b" || merge.Path != "use.<<" || merge.Line != 3 {
		t.Errorf("<< = %+v", merge)
	}
	items := root.Get("list").Items()
	if items[0].Value != "v" || items[1].Value != "s" || items[1].Path != "list.[1]" {
		t.Errorf("list = %+v %+v", items[0], items[1])
	}
	if n := root.Get("other"); n.Kind != KindScalar || n.Value != "b" {
		t.Errorf("other = %+v", n)
	}
	wantPathErr(t, "CheckKeys <<", use.CheckKeys("y"), "use.<<")
	// Jackson reads an alias of an unknown anchor as a string too; yaml.v3 refuses it.
	if _, err := Parse([]byte("a: *nope\n")); err == nil {
		t.Error("an unknown anchor parses")
	}
	if _, err := Parse([]byte("*a: 1\n")); err == nil {
		t.Error("an alias key parses")
	}
	if pe := parseErr(t, "? [a]\n: 1\n"); pe.Path != "" {
		t.Errorf("complex key: %v", pe)
	}
}

func keysOf(n *Node) []string {
	var keys []string
	for _, e := range n.Entries() {
		keys = append(keys, e.Key)
	}
	return keys
}

// Plain scalars that SnakeYAML resolves to floats Java cannot parse fail the whole document.
func TestParse_malformedNumber(t *testing.T) {
	for _, v := range []string{".nan", ".NaN", ".inf", "-.Inf", "1:30.5", "!!float abc", "!!int 0x", "!!int 09", "!!int 08", "!!int 0b2", "!!binary '#'"} {
		pe := parseErr(t, "a: 1\nb: "+v+"\n")
		if pe.Path != "" || !strings.Contains(pe.Error(), "line 2") {
			t.Errorf("%s: %v", v, pe)
		}
	}
}

func TestParse_tabs(t *testing.T) {
	refused := []string{
		"a:\tb\n", "\ta: b\n", "a: b\n\t\nc: d\n", "a: [b,\tc]\n", "a:\n\t- b\n", "a: b\n\t# c\n",
		"a: [\tb]\n", "a: {b:\tc}\n", "a: b\n  \tc\n", "a: >\n  x\n\ty\n", "a:\n\tb\n", "a: &x\tb\n",
		"a:\n  -\tb\n", "a: |\n\tx\n", "a: !!str\tb\n", "a: {b:[\tc]}\n", "a: b]\nc: [d,\te]\n",
		"a: |\n    x\n  \ty\n", "a: x|\n  \tb\n", "a: [b, |\n  \tc]\n", "a: [&x,\tb]\n", "a: {b: c}\nd: \te\n",
		"? \ta\n", "a: |\n  x\nb:\tc\n", "a: [\n\tb]\n", "a: \"b\"\nc:\td\n", "a: 'b'\nc:\td\n",
	}
	for _, src := range refused {
		if pe := parseErr(t, src); pe.Path != "" || !strings.Contains(pe.Error(), "a tab cannot start a token") {
			t.Errorf("%q: %v", src, pe)
		}
	}
	if pe := parseErr(t, "a: b\nc:\n  \td\n"); pe.Error() != "line 3, column 3: a tab cannot start a token" {
		t.Errorf("position: %v", pe)
	}
	accepted := []string{
		"a: b\t\n", "a: b\t# c\n", "a: b\tc\n", "a: \"b\t\"\n", "a: b\n# c\twith tab\n", "a: |\n  x\ty\n",
		"a: b \t\n", "a\t: b\n", "a:\n  - b\t\n", "a: [b\t, c]\n", "a: 'b\n\tc'\n", "a: \"b\\\"\t\"\n",
		"a: 'it''s\t'\n", "x: &x v\na: *x\t\n", "a: b#\tc\n", "a: |\n\n  x\n  \ty\nb: c\r\n",
		"a: b # c:\td\n", "#c:\td\na: b\n", "a: b\t# c:\td\n", "a: \"b\\\": \tc\"\n", "a: 'it'': \tb'\n",
		"a: [b]\nc: d,\te\n", "a: {b: c}\nd: e,\tf\n", "a: [&x b]\t\n", "a: |\n  x\n  \ty\n",
		"a: \"b\n\tc\"\n", "a: 'b'\t\n", "a: \"b\"\t\n",
	}
	for _, src := range accepted {
		mustParse(t, src)
	}
}

func TestCheckKeys(t *testing.T) {
	root := mustParse(t, "server: {port: 1, fooBar: 2, Port: 3}\nnull: ~\nscalar: x\nlist: [a]\n")
	server := root.Get("server")
	err := server.CheckKeys("port", "Port")
	if err == nil {
		t.Fatal("unknown key accepted")
	}
	var pe *PathError
	if !errors.As(err, &pe) || pe.Path != "server.fooBar" || err.Error() != "server.fooBar: Unrecognized field" {
		t.Errorf("err = %v", err)
	}
	wantPathErr(t, "keys are case-sensitive", server.CheckKeys("port", "fooBar"), "server.Port")
	if err := server.CheckKeys("port", "fooBar", "Port"); err != nil {
		t.Errorf("known keys: %v", err)
	}
	var missing *Node
	if missing.CheckKeys() != nil || root.Get("null").CheckKeys() != nil {
		t.Error("CheckKeys on an absent node must pass")
	}
	for _, k := range []string{"scalar", "list"} {
		wantPathErr(t, k, root.Get(k).CheckKeys(), k)
	}
}

func TestNodeAccessors(t *testing.T) {
	root := mustParse(t, "m: {a: 1}\ns: [x, y]\nv: z\n")
	var missing *Node
	if missing.Get("a") != nil || missing.Entries() != nil || missing.Items() != nil {
		t.Error("nil node accessors")
	}
	if root.Get("s").Get("a") != nil || root.Get("v").Entries() != nil || root.Get("m").Items() != nil {
		t.Error("wrong-kind accessors must return nil")
	}
	if len(root.Get("s").Items()) != 2 || len(root.Get("m").Entries()) != 1 {
		t.Error("accessors")
	}
	if KindNull.String() != "null" || KindScalar.String() != "scalar" || KindMapping.String() != "mapping" || KindSequence.String() != "sequence" || Kind(9).String() != "Kind(9)" {
		t.Error("Kind.String")
	}
}

func TestPathError(t *testing.T) {
	inner := errors.New("boom")
	e := &PathError{Path: "a.b", Err: inner}
	if e.Error() != "a.b: boom" || !errors.Is(e, inner) || !errors.Is(e.Unwrap(), inner) {
		t.Errorf("PathError = %v", e)
	}
	if (&PathError{Err: inner}).Error() != "boom" {
		t.Error("root PathError")
	}
}
