package cassandra

// Java member (CassandraOperationsDao)     | Go member                         | Notes
// CassandraOperationsDao(session)          | NewOperationsDAO                  |
// storeOperations                          | OperationsDAO.StoreOperations     | Kept for five minutes: the table's default_time_to_live. Waits for the write and returns its error (Java does neither).
// listOperations                           | OperationsDAO.ListOperations      | The previous minute is asked only when the current one has none (Java asks both at once).
// purgeNodeOperations                      | OperationsDAO.PurgeNodeOperations | Does nothing, as Java: the rows expire.
// TIME_BUCKET_FORMATTER                    | minuteBucket                      | Deviation: in UTC (Java: the JVM's zone), as timeBucket.

import (
	"context"
	"errors"
	"fmt"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

const (
	insertOperations = "INSERT INTO node_operations(cluster, type, time_bucket, host, ts, data) values(?,?,?,?,?,?)"
	listOperations   = "SELECT data FROM node_operations WHERE cluster = ? AND type = ? and time_bucket = ? and host = ? LIMIT 1"
)

// OperationsDAO is CassandraOperationsDao: the streaming and compaction operations of the nodes,
// which the instance that can reach a node stores for the others.
type OperationsDAO struct {
	session *gocql.Session
	clock   storage.Clock
}

// NewOperationsDAO returns the DAO on session, which is open on Reaper's keyspace.
func NewOperationsDAO(session *gocql.Session, clock storage.Clock) *OperationsDAO {
	return &OperationsDAO{session: session, clock: clock}
}

// minuteBucket names the minute that holds t.
func minuteBucket(t time.Time) string {
	return t.UTC().Format("200601021504")
}

// StoreOperations stores the host's operations in the current minute, over those already there.
//
// Java: CassandraOperationsDao.storeOperations
func (d *OperationsDAO) StoreOperations(ctx context.Context, clusterName string, opType storage.OpType, host, operationsJSON string) error {
	now := d.clock.Now()
	if err := d.session.Query(insertOperations, clusterName, string(opType), minuteBucket(now), host, now, operationsJSON).ExecContext(ctx); err != nil {
		return fmt.Errorf("store the %s operations of %s: %w", opType, host, err)
	}
	return nil
}

// ListOperations returns the host's operations of the current minute, else of the previous one,
// else "".
//
// Java: CassandraOperationsDao.listOperations
func (d *OperationsDAO) ListOperations(ctx context.Context, clusterName string, opType storage.OpType, host string) (string, error) {
	now := d.clock.Now()
	for _, at := range []time.Time{now, now.Add(-time.Minute)} {
		var data string
		err := d.session.Query(listOperations, clusterName, string(opType), minuteBucket(at), host).ScanContext(ctx, &data)
		if err == nil {
			return data, nil
		}
		if !errors.Is(err, gocql.ErrNotFound) {
			return "", fmt.Errorf("read the %s operations of %s: %w", opType, host, err)
		}
	}
	return "", nil
}

// PurgeNodeOperations does nothing: the operations expire.
//
// Java: CassandraOperationsDao.purgeNodeOperations
func (d *OperationsDAO) PurgeNodeOperations(context.Context) error { return nil }
