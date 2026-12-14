package core

// Java field / member                      | Go field / member                    | Notes
// CompactionStats.pendingCompactions       | CompactionStats.PendingCompactions   | *int; nil stands for an empty Optional<Integer> (JSON null).
// CompactionStats.activeCompactions        | CompactionStats.ActiveCompactions    | Filled by ClusterFacade.ListCompactionStatsDirect (RGO-19).
// CompactionStats.Builder                  | (struct literal)                     | Builder validates nothing.
// Compaction.id, type, keyspace, table     | Compaction.ID, Type, Keyspace, Table | string.
// Compaction.progress, total               | Compaction.Progress, Total           | int64 (Java Long; never null on the kept path, which parses them).
// Compaction.unit                          | Compaction.Unit                      | string.
// Compaction.Builder                       | (struct literal)                     | Builder validates nothing.
//
// JSON names are Jackson's getter names, in field declaration order. @JsonDeserialize is RGO-37's.

// CompactionStats holds a node's pending compaction count and its running compactions.
type CompactionStats struct {
	PendingCompactions *int         `json:"pendingCompactions"`
	ActiveCompactions  []Compaction `json:"activeCompactions"`
}

// Compaction is one running compaction on a node.
type Compaction struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Keyspace string `json:"keyspace"`
	Table    string `json:"table"`
	Progress int64  `json:"progress"`
	Total    int64  `json:"total"`
	Unit     string `json:"unit"`
}
