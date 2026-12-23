package config

import "github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"

// classify warns about, or refuses, the keys Go reads and does not support.
func classify(d *decoder, root *yamldoc.Node, c *Config) {
	if n := root.Get("cassandra"); !n.IsAbsent() && isSQLiteStorage(c.StorageType) {
		d.warn("cassandra", ignoredReasons["REAPER_CASS_"])
	}
	// Java unboxes these Booleans at startup: an explicit null is its NullPointerException.
	for _, path := range [][2]string{{"accessControl", "enabled"}, {"autoScheduling", "enabled"}} {
		if block := root.Get(path[0]); !block.IsAbsent() {
			if n := block.Get(path[1]); n != nil && n.IsAbsent() {
				d.refuse(path[0]+"."+path[1], "is null; Java Reaper fails to start with it (NullPointerException). Set it to true or false.")
			}
		}
	}
}
