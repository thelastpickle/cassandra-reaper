package core

import "fmt"

// Java field / member                  | Go field / member           | Notes
// Table.name                           | Table.Name                  |
// Table.compactionStrategy             | Table.CompactionStrategy    | Empty becomes "UNKNOWN" in NewTable.
// Table.DEFAULT_COMPACTION_STRATEGY    | defaultCompactionStrategy   | "UNKNOWN".
// Table.builder()/Builder              | NewTable(name, strategy)    | Call-once and must-set-name checks cannot fail with a plain constructor, so the builder is dropped.
// Table.toString()                     | Table.String()              | {name=%s, compactionStrategy=%s}.

const defaultCompactionStrategy = "UNKNOWN"

// Table is a Cassandra table and its compaction strategy.
type Table struct {
	Name               string
	CompactionStrategy string
}

// NewTable returns a Table; an empty compactionStrategy becomes "UNKNOWN".
func NewTable(name, compactionStrategy string) Table {
	if compactionStrategy == "" {
		compactionStrategy = defaultCompactionStrategy
	}
	return Table{Name: name, CompactionStrategy: compactionStrategy}
}

// String returns {name=..., compactionStrategy=...}.
func (t Table) String() string {
	return fmt.Sprintf("{name=%s, compactionStrategy=%s}", t.Name, t.CompactionStrategy)
}
