//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// The scenarios' keyspaces: one per scenario, so no two scenarios share a repair unit.
const (
	ksFull     = "e2e_full"
	ksIncr     = "e2e_incr"
	ksPause    = "e2e_pause"
	ksRestart  = "e2e_restart"
	ksSched    = "e2e_sched"
	ksOverlap  = "e2e_overlap"
	ksRF1      = "e2e_rf1"
	baseRows   = 2000 // rows written to every table at CONSISTENCY ONE with all nodes up
	missedRows = 200  // rows written to the RF=3 tables while cassandra-3 is down, without hints
)

var (
	rf3Keyspaces = []string{ksFull, ksIncr, ksPause, ksRestart, ksSched, ksOverlap}
	rf3Tables    = []string{"t1", "t2", "t3"}
)

func schemaCQL() string {
	var b strings.Builder
	table := func(ks, t string) {
		fmt.Fprintf(&b, "CREATE TABLE IF NOT EXISTS %s.%s (id int PRIMARY KEY, v text);\n", ks, t)
	}
	for _, ks := range rf3Keyspaces {
		fmt.Fprintf(&b, "CREATE KEYSPACE IF NOT EXISTS %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3};\n", ks)
		for _, t := range rf3Tables {
			table(ks, t)
		}
	}
	fmt.Fprintf(&b, "CREATE KEYSPACE IF NOT EXISTS %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};\n", ksRF1)
	table(ksRF1, "t1")
	return b.String()
}

// rowsCSV is id,v for ids [from, to).
func rowsCSV(from, to int) string {
	var b strings.Builder
	for i := from; i < to; i++ {
		fmt.Fprintf(&b, "%d,value-%d-%s\n", i, i, strings.Repeat("x", 64))
	}
	return b.String()
}

// cql runs statements with cqlsh on cassandra-1.
func cql(stmts string) (string, error) {
	return composeIn(strings.NewReader(stmts), "exec", "-T", "cassandra-1", "cqlsh")
}

func nodetool(node string, args ...string) error {
	_, err := compose(append([]string{"exec", "-T", node, "nodetool"}, args...)...)
	return err
}

// missedCQL inserts ids [from, to) into ks.t in unlogged batches. cqlsh sends every statement to
// the node it runs on, so that node coordinates every write.
func missedCQL(ks, t string, from, to int) string {
	var b strings.Builder
	for i := from; i < to; i++ {
		if (i-from)%40 == 0 {
			b.WriteString("BEGIN UNLOGGED BATCH\n")
		}
		fmt.Fprintf(&b, "INSERT INTO %s.%s (id, v) VALUES (%d, 'missed-%d');\n", ks, t, i, i)
		if (i-from)%40 == 39 || i == to-1 {
			b.WriteString("APPLY BATCH;\n")
		}
	}
	return b.String()
}

// loadData creates the keyspaces and writes the rows:
//   - baseRows rows in every table with all three nodes up (cqlsh COPY FROM a CSV on cassandra-1);
//   - missedRows more rows in every RF=3 table at CONSISTENCY ONE through cassandra-1 while
//     cassandra-1 sees cassandra-3 down (nodetool disablegossip on cassandra-3) and has hinted
//     handoff off, so cassandra-3 never gets them: the repairs have ranges out of sync to stream;
//   - a flush on every node.
//
// With E2E_REUSE=1 and the data already there (the last missed row reads back), it does nothing.
func loadData() error {
	var err error
	for try := 0; try < 30; try++ { // CQL may accept clients a little after the readiness probe
		if _, err = cql(schemaCQL()); err == nil {
			break
		}
		time.Sleep(2 * time.Second)
	}
	if err != nil {
		return fmt.Errorf("creating the schema: %w", err)
	}
	last := baseRows + missedRows - 1
	if out, err := cql(fmt.Sprintf("SELECT id FROM %s.t3 WHERE id = %d;", ksOverlap, last)); err == nil && strings.Contains(out, "(1 rows)") {
		fmt.Println("e2e: data already loaded")
		return nil
	}
	if _, err := composeIn(strings.NewReader(rowsCSV(0, baseRows)), "exec", "-T", "cassandra-1", "sh", "-c", "cat > /tmp/e2e_base.csv"); err != nil {
		return err
	}
	var copyBase, insertMissed strings.Builder
	for _, ks := range rf3Keyspaces {
		for _, t := range rf3Tables {
			fmt.Fprintf(&copyBase, "COPY %s.%s (id, v) FROM '/tmp/e2e_base.csv';\n", ks, t)
			insertMissed.WriteString(missedCQL(ks, t, baseRows, baseRows+missedRows))
		}
	}
	fmt.Fprintf(&copyBase, "COPY %s.t1 (id, v) FROM '/tmp/e2e_base.csv';\n", ksRF1)
	if _, err := cql(copyBase.String()); err != nil {
		return fmt.Errorf("writing the rows: %w", err)
	}

	// cassandra-3 misses the next rows.
	if err := nodetool("cassandra-1", "disablehandoff"); err != nil {
		return err
	}
	if err := nodetool("cassandra-3", "disablegossip"); err != nil {
		return err
	}
	err = Poll(context.Background(), "cassandra-3 down for cassandra-1", 2*time.Second, 3*time.Minute, func() (bool, error) {
		up, _, err := upNodes("cassandra-1")
		return err == nil && up == 2, nil
	})
	if err == nil {
		_, err = cql("CONSISTENCY ONE;\n" + insertMissed.String())
	}
	if e := nodetool("cassandra-3", "enablegossip"); err == nil {
		err = e
	}
	if e := nodetool("cassandra-1", "enablehandoff"); err == nil {
		err = e
	}
	if err != nil {
		return fmt.Errorf("writing the rows cassandra-3 misses: %w", err)
	}
	if err := waitRing(3 * time.Minute); err != nil {
		return err
	}
	for _, n := range nodes {
		if err := nodetool(n, "flush"); err != nil {
			return err
		}
	}
	return nil
}
