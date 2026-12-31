//go:build e2e

package multi

import (
	"fmt"
	"math/rand/v2"
	"sync"
)

// The keyspaces to repair. Their replication decides what the scenarios can show.
const (
	// ksSpread has one replica in each DC: segments with different replicas can run at once.
	ksSpread = "multi_spread"
	// ksEverywhere has a replica on every node, so its segments run one after the other, and every
	// node replicates every other node's ranges.
	ksEverywhere = "multi_everywhere"
	// ksSchedule is as ksEverywhere, for the schedules.
	ksSchedule = "multi_schedule"
	// ksDC2 has replicas in dc2 only.
	ksDC2 = "multi_dc2"
	// ksBig is as ksSpread, with enough data for a segment to last seconds when validation is
	// throttled: an instance can be killed in the middle of one.
	ksBig = "multi_big"

	rows    = 500
	bigRows = 60000
)

var replication = map[string]string{
	ksSpread:     "'dc1': 1, 'dc2': 1",
	ksEverywhere: "'dc1': 2, 'dc2': 2",
	ksSchedule:   "'dc1': 2, 'dc2': 2",
	ksDC2:        "'dc2': 2",
	ksBig:        "'dc1': 1, 'dc2': 1",
}

// loadData creates the keyspaces with tables t1 and t2 and writes their rows; it does nothing when
// they are there (E2E_REUSE=1).
func loadData() error {
	for ks, dcs := range replication {
		count := rows
		if ks == ksBig {
			count = bigRows
		}
		if err := session.Query(fmt.Sprintf("CREATE KEYSPACE IF NOT EXISTS %s WITH replication = {'class': 'NetworkTopologyStrategy', %s}", ks, dcs)).Exec(); err != nil {
			return err
		}
		for _, table := range []string{"t1", "t2"} {
			if err := session.Query(fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s.%s (id int PRIMARY KEY, v blob)", ks, table)).Exec(); err != nil {
				return err
			}
			if err := writeRows(ks+"."+table, count); err != nil {
				return fmt.Errorf("writing the rows of %s.%s: %w", ks, table, err)
			}
		}
	}
	for _, n := range nodes {
		if _, err := nodetool(n, "flush"); err != nil {
			return err
		}
	}
	return nil
}

// writeRows writes ids [0, count) with 1 KiB of bytes that do not compress.
func writeRows(table string, count int) error {
	var last int
	if err := session.Query("SELECT id FROM "+table+" WHERE id = ?", count-1).Scan(&last); err == nil {
		return nil
	}
	const writers = 32
	errs := make([]error, writers)
	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			random := rand.NewChaCha8([32]byte{byte(w)})
			for id := w; id < count && errs[w] == nil; id += writers {
				v := make([]byte, 1024)
				_, _ = random.Read(v)
				errs[w] = session.Query("INSERT INTO "+table+" (id, v) VALUES (?, ?)", id, v).Exec()
			}
		})
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}
