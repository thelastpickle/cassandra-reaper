package service

// Java member                     | Go member                      | Notes
// LOG                             | (none)                         | Java's PurgeService never logs; RGO-43's scheduler logs the count.
// context, repairRunDao           | appCtx, repairRunDao           |
// create                          | NewPurgeService                |
// purgeDatabase                   | PurgeDatabase                  | Returns the storage error Java would throw. Java bug fixed (2026-12-16): depth runs on the runs the date pass left, and only runs actually deleted are counted.
// purgeRepairRunsByHistoryDepth   | purgeRepairRunsByHistoryDepth  | A terminated run without end time sorts last (Java: NullPointerException; only reachable with hand-edited data).
// purgeRepairRunsByDate           | purgeRepairRunsByDate          | A terminated run without end time counts as before any date (Java: NullPointerException).
// purgeMetrics                    | purgeMetrics                   |

import (
	"context"
	"slices"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config"
	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/storage"
)

// PurgeService deletes terminated repair runs by age and by number kept per repair unit.
//
// Java: PurgeService
type PurgeService struct {
	appCtx       *AppContext
	repairRunDao storage.RepairRunDAO
}

// NewPurgeService returns a purge service deleting through repairRunDao.
//
// Java: PurgeService.create
func NewPurgeService(appCtx *AppContext, repairRunDao storage.RepairRunDAO) *PurgeService {
	return &PurgeService{appCtx: appCtx, repairRunDao: repairRunDao}
}

// PurgeDatabase deletes, per cluster, the terminated runs that ended more than
// PurgeRecordsAfterInDays days ago and those beyond the NumberOfRunsToKeepPerUnit latest of
// their unit, and returns how many runs it deleted.
//
// Deviation (decision 2026-12-16): Java runs both passes on the same list, so a run deleted by
// date is deleted again by depth and counted twice. Go runs the depth pass on the runs the date
// pass left, and counts only deletions that found the run. The set of runs deleted is the same
// (the date pass removes the oldest), only the count differs.
//
// Java: PurgeService.purgeDatabase
func (s *PurgeService) PurgeDatabase(ctx context.Context) (int, error) {
	purgedRuns := 0
	cfg := s.appCtx.Config
	if cfg.NumberOfRunsToKeepPerUnit != 0 || cfg.PurgeRecordsAfterInDays != 0 {
		// List clusters
		clusters, err := s.appCtx.Storage.ClusterDao().GetClusters(ctx)
		if err != nil {
			return purgedRuns, err
		}

		// List repair runs
		for _, cluster := range clusters {
			// 0: Java's Optional.empty(), at most 1000 runs.
			repairRuns, err := s.repairRunDao.GetRepairRunsForCluster(ctx, cluster.Name, 0)
			if err != nil {
				return purgedRuns, err
			}

			if cfg.PurgeRecordsAfterInDays > 0 {
				// Purge all runs that are older than threshold
				var n int
				n, repairRuns, err = s.purgeRepairRunsByDate(ctx, repairRuns)
				purgedRuns += n
				if err != nil {
					return purgedRuns, err
				}
			}

			if cfg.NumberOfRunsToKeepPerUnit > 0 {
				// Purge units that have more runs than the threshold
				n, err := s.purgeRepairRunsByHistoryDepth(ctx, repairRuns)
				purgedRuns += n
				if err != nil {
					return purgedRuns, err
				}
			}
		}
	}
	return purgedRuns, s.purgeMetrics(ctx)
}

// purgeMetrics deletes the expired metrics and node operations from storage in SIDECAR mode. The
// Cassandra storage has nothing to do: they expire.
//
// Java: PurgeService.purgeMetrics
func (s *PurgeService) purgeMetrics(ctx context.Context) error {
	distributed, ok := storage.AsDistributed(s.appCtx.Storage)
	if !ok || s.appCtx.Config.DatacenterAvailability != config.DatacenterAvailabilitySidecar {
		return nil
	}
	if err := distributed.PurgeMetrics(ctx); err != nil {
		return err
	}
	return distributed.OperationsDao().PurgeNodeOperations(ctx)
}

// purgeRepairRunsByHistoryDepth deletes, per repair unit, the terminated runs beyond the
// NumberOfRunsToKeepPerUnit latest by end time, and returns how many it deleted.
//
// Java: PurgeService.purgeRepairRunsByHistoryDepth
func (s *PurgeService) purgeRepairRunsByHistoryDepth(ctx context.Context, repairRuns []core.RepairRun) (int, error) {
	purgedRuns := 0
	repairRunsByRepairUnit := map[core.UUID][]core.RepairRun{}
	for _, run := range repairRuns {
		if run.RunState.IsTerminated() { // only delete terminated runs
			repairRunsByRepairUnit[run.RepairUnitID] = append(repairRunsByRepairUnit[run.RepairUnitID], run)
		}
	}
	// Map order does not matter: groups are independent and only the count is returned.
	for _, repairRunsForUnit := range repairRunsByRepairUnit {
		// Latest end time first; a zero end time (Java: NPE) is the oldest. Stable, as List.sort.
		slices.SortStableFunc(repairRunsForUnit, func(r1, r2 core.RepairRun) int {
			return r2.EndTime.Compare(r1.EndTime)
		})
		for i := s.appCtx.Config.NumberOfRunsToKeepPerUnit; i < len(repairRunsForUnit); i++ {
			_, found, err := s.repairRunDao.DeleteRepairRun(ctx, repairRunsForUnit[i].ID)
			if err != nil {
				return purgedRuns, err
			}
			if found { // Java counts every call, found or not
				purgedRuns++
			}
		}
	}

	return purgedRuns, nil
}

// purgeRepairRunsByDate deletes the terminated runs that ended before now minus
// PurgeRecordsAfterInDays days, in list order. It returns how many it deleted and the runs it
// left (Go-only, so the depth pass does not delete them again).
//
// Java: PurgeService.purgeRepairRunsByDate
func (s *PurgeService) purgeRepairRunsByDate(ctx context.Context, repairRuns []core.RepairRun) (int, []core.RepairRun, error) {
	purgedRuns := 0
	kept := make([]core.RepairRun, 0, len(repairRuns))
	threshold := s.appCtx.Clock.Now().AddDate(0, 0, -s.appCtx.Config.PurgeRecordsAfterInDays)
	for i, run := range repairRuns {
		if !run.RunState.IsTerminated() || // only delete terminated runs
			!run.EndTime.Before(threshold) { // filter by date
			kept = append(kept, run)
			continue
		}
		_, found, err := s.repairRunDao.DeleteRepairRun(ctx, run.ID)
		if err != nil {
			return purgedRuns, append(kept, repairRuns[i:]...), err
		}
		if found { // Java counts every call, found or not
			purgedRuns++
		}
	}
	return purgedRuns, kept, nil
}
