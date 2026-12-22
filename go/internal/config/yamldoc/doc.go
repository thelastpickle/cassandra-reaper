// Package yamldoc reads a cassandra-reaper.yml the way Reaper's Java build does: Dropwizard
// parses it with Jackson's YAML parser (SnakeYAML underneath) into a tree, then Jackson binds
// the tree to the configuration classes.
//
// Parse gives that tree as Nodes. go.yaml.in/yaml/v3 does the parsing, but every scalar is
// typed by SnakeYAML's YAML 1.1 rules as Jackson applies them, never by yaml.v3's: yes, on and
// off are booleans, 010 is octal, 1_000 is an integer, ~ and an empty value are null. Jackson
// resolves neither aliases nor merge keys: an alias reads as a string holding the anchor's
// name, and << is an ordinary key. Only the first document is read; a key given twice keeps
// its last value.
//
// The typed reads on Node (Int, Bool, Str, ...) apply Jackson's coercions from that typed
// scalar to the Java type, so they accept and refuse what Java accepts and refuses. Each read
// reports a null or absent node as not present, with no error, so callers apply the Java
// default. Where Java tells an explicit null from an absent key (a primitive setter turns
// null into 0, a field initializer is overwritten by null), the caller checks n != nil.
//
// Paths use Jackson's notation, as in Dropwizard's messages: keys joined by dots, sequence
// items as ".[i]" ("server.applicationConnectors.[0].port"). Every error is a *PathError.
//
// testdata/jackson holds the captures of the Java behavior that the tests replay.
package yamldoc
