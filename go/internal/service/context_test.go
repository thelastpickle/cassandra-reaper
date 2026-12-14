package service

import "github.com/thelastpickle/cassandra-reaper/go/internal/testutil/enginetest"

var _ ClusterFacade = (*enginetest.FakeClusterFacade)(nil)
