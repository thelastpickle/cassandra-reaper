package yamldoc

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"strconv"

	"go.yaml.in/yaml/v3"
)

// Kind is the shape of a Node.
type Kind int

// The kinds of Node. A YAML null (~, null, an empty value, !!null) is KindNull.
const (
	KindNull Kind = iota
	KindScalar
	KindMapping
	KindSequence
)

func (k Kind) String() string {
	switch k {
	case KindNull:
		return "null"
	case KindScalar:
		return "scalar"
	case KindMapping:
		return "mapping"
	case KindSequence:
		return "sequence"
	}
	return "Kind(" + strconv.Itoa(int(k)) + ")"
}

// Node is one value of the document.
type Node struct {
	Kind   Kind
	Path   string // Jackson notation: "" for the root, "server.applicationConnectors.[0].port"
	Line   int    // 1-based source line
	Value  string // scalar text as written, after YAML unquoting (an alias: the anchor's name); "" otherwise
	Quoted bool   // the scalar was single- or double-quoted, or a block scalar

	scalar  scalar // the scalar as Jackson's parser typed it
	entries []Entry
	items   []*Node
}

// Entry is one key of a mapping.
type Entry struct {
	Key  string
	Node *Node
}

// PathError is an error about the value at Path.
type PathError struct {
	Path string
	Err  error
}

func (e *PathError) Error() string {
	if e.Path == "" {
		return e.Err.Error()
	}
	return e.Path + ": " + e.Err.Error()
}

func (e *PathError) Unwrap() error { return e.Err }

// unrecognizedError is Dropwizard's message for a key the Java class does not declare. A type,
// not errors.New, because the message is capitalized.
type unrecognizedError struct{}

func (unrecognizedError) Error() string { return "Unrecognized field" }

var errUnrecognized error = unrecognizedError{}

// IsUnrecognized reports whether err is the "Unrecognized field" error of a key the Java class
// does not declare (Dropwizard prints it "Unrecognized field at: <path>").
func IsUnrecognized(err error) bool { return errors.Is(err, errUnrecognized) }

// ErrEmpty is Parse's error for a source with no document (empty, or comments only), which
// Dropwizard prints "Configuration at <file> must not be empty".
var ErrEmpty = errors.New("configuration must not be empty")

// Parse reads the first YAML document of src. The root must be a mapping.
func Parse(src []byte) (*Node, error) {
	if err := checkTabs(src); err != nil {
		return nil, &PathError{Err: err}
	}
	var doc yaml.Node
	if err := yaml.NewDecoder(bytes.NewReader(src)).Decode(&doc); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, &PathError{Err: ErrEmpty}
		}
		return nil, &PathError{Err: fmt.Errorf("malformed YAML: %w", err)}
	}
	if len(doc.Content) == 0 {
		return nil, &PathError{Err: errors.New("configuration must not be null")}
	}
	root, err := convert(doc.Content[0], "")
	if err != nil {
		return nil, err
	}
	switch root.Kind {
	case KindMapping:
		return root, nil
	case KindNull:
		return nil, &PathError{Err: errors.New("configuration must not be null")}
	}
	return nil, &PathError{Err: fmt.Errorf("configuration must be a mapping, not a %s", root.Kind)}
}

func convert(y *yaml.Node, path string) (*Node, error) {
	n := &Node{Path: path, Line: y.Line}
	switch y.Kind {
	case yaml.MappingNode:
		n.Kind = KindMapping
		return n, convertMapping(n, y)
	case yaml.SequenceNode:
		n.Kind = KindSequence
		n.items = make([]*Node, 0, len(y.Content))
		for i, c := range y.Content {
			item, err := convert(c, path+".["+strconv.Itoa(i)+"]")
			if err != nil {
				return nil, err
			}
			n.items = append(n.items, item)
		}
		return n, nil
	case yaml.AliasNode:
		// Jackson's parser reports an alias as a string holding the anchor's name.
		n.Kind, n.Value, n.scalar = KindScalar, y.Value, scalar{tok: tokString, text: y.Value}
		return n, nil
	}
	n.Value = y.Value
	n.Quoted = y.Style&(yaml.SingleQuotedStyle|yaml.DoubleQuotedStyle|yaml.LiteralStyle|yaml.FoldedStyle) != 0
	s, err := resolve(y.Value, tagOf(y), !n.Quoted)
	if err != nil {
		return nil, &PathError{Err: fmt.Errorf("line %d: %w", y.Line, err)}
	}
	n.scalar = s
	n.Kind = KindScalar
	if s.tok == tokNull {
		n.Kind = KindNull
	}
	return n, nil
}

func convertMapping(n *Node, y *yaml.Node) error {
	index := map[string]int{}
	for i := 0; i < len(y.Content); i += 2 {
		k := y.Content[i]
		if k.Kind != yaml.ScalarNode {
			return &PathError{Path: n.Path, Err: fmt.Errorf("line %d: a key must be a scalar", k.Line)}
		}
		child, err := convert(y.Content[i+1], joinKey(n.Path, k.Value))
		if err != nil {
			return err
		}
		// Jackson's tree keeps the last value of a key given twice, at the first one's place.
		if at, dup := index[k.Value]; dup {
			n.entries[at].Node = child
			continue
		}
		index[k.Value] = len(n.entries)
		n.entries = append(n.entries, Entry{Key: k.Value, Node: child})
	}
	return nil
}

func joinKey(path, key string) string {
	if path == "" {
		return key
	}
	return path + "." + key
}

// tagOf returns the scalar's explicit tag, "" when it has none.
func tagOf(y *yaml.Node) string {
	if y.Style&yaml.TaggedStyle == 0 {
		return ""
	}
	return y.Tag
}

// Get returns the value of key; nil when n is nil, not a mapping, or has no such key.
func (n *Node) Get(key string) *Node {
	for _, e := range n.Entries() {
		if e.Key == key {
			return e.Node
		}
	}
	return nil
}

// Entries returns a mapping's entries in source order; nil for any other node.
func (n *Node) Entries() []Entry {
	if n == nil || n.Kind != KindMapping {
		return nil
	}
	return n.entries
}

// Items returns a sequence's items; nil for any other node.
func (n *Node) Items() []*Node {
	if n == nil || n.Kind != KindSequence {
		return nil
	}
	return n.items
}

// IsAbsent reports whether n is missing or null.
func (n *Node) IsAbsent() bool { return n == nil || n.Kind == KindNull }

// CheckKeys fails on the first key of the mapping n, in source order, that is not in known,
// with Dropwizard's "Unrecognized field" at that key's path. Keys are case-sensitive. An absent
// node passes; any other node that is not a mapping fails at its own path.
func (n *Node) CheckKeys(known ...string) error {
	if n.IsAbsent() {
		return nil
	}
	if n.Kind != KindMapping {
		return &PathError{Path: n.Path, Err: fmt.Errorf("expected a mapping, not a %s", n.Kind)}
	}
	set := make(map[string]bool, len(known))
	for _, k := range known {
		set[k] = true
	}
	for _, e := range n.entries {
		if !set[e.Key] {
			return &PathError{Path: e.Node.Path, Err: errUnrecognized}
		}
	}
	return nil
}
