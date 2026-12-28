package yamldoc

// StringList reads a List<String>: a sequence of scalars, each read as Str reads it. A null
// item reads as "" (Java keeps a null). The list is non-nil when present; a scalar or a
// mapping is refused, as Jackson refuses it.
func (n *Node) StringList() ([]string, bool, error) {
	if n.IsAbsent() {
		return nil, false, nil
	}
	if n.Kind != KindSequence {
		return nil, false, n.errorf("expected a list, not a %s", n.Kind)
	}
	list := make([]string, 0, len(n.items))
	for _, item := range n.items {
		s, _, err := item.Str()
		if err != nil {
			return nil, false, err
		}
		list = append(list, s)
	}
	return list, true, nil
}

// StringMap reads a Map<String, scalar>: a mapping whose values are scalars or null, in source
// order, for the caller to read with the value's type. A scalar or a sequence is refused, as is
// a value that is a mapping or a sequence.
func (n *Node) StringMap() ([]Entry, bool, error) {
	if n.IsAbsent() {
		return nil, false, nil
	}
	if n.Kind != KindMapping {
		return nil, false, n.errorf("expected a mapping, not a %s", n.Kind)
	}
	for _, e := range n.entries {
		if e.Node.Kind == KindMapping || e.Node.Kind == KindSequence {
			return nil, false, e.Node.errorf("expected a scalar, not a %s", e.Node.Kind)
		}
	}
	return append([]Entry{}, n.entries...), true, nil
}
