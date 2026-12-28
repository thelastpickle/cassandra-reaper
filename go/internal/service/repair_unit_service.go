package service

// Java member                                   | Go member                                 | Notes
// LOG                                           | logging.For(repairUnitServiceLogger)      | Messages render the same text as Java's SLF4J output; the exception goes in an "error" attribute.
// BLACKLISTED_STRATEGEIS                        | blacklistedStrategies                     |
// context, clusterFacade                        | appCtx, clusterFacade                     | clusterFacade is read from appCtx once, as Java's supplier.get() in the constructor.
// create(context)                               | NewRepairUnitService                      |
// create(context, supplier) (@VisibleForTesting)| (none)                                    | Tests set AppContext.ClusterFacade before NewRepairUnitService.
// versionCompare (driver Version.parse)         | versionCompare                            | management.VersionCompare; an unparseable or null ("") version is an *IllegalArgumentError, as Version.parse throws IllegalArgumentException.
// isBlackListedCompactionStrategy               | isBlackListedCompactionStrategy           |
// findBlacklistedCompactionStrategyTables       | FindBlacklistedCompactionStrategyTables   | Sets become sorted, de-duplicated []string throughout.
// getTablesToRepair                             | GetTablesToRepair                         | Exported: RGO-22 and the API call it. checkState → *IllegalStateError with Java's message.
// getTableNamesForKeyspace                      | GetTableNamesForKeyspace                  | Facade errors logged and swallowed (empty set), as in Java.
// listRepairTables                              | listRepairTables                          |
// getOrCreateRepairUnit(cluster, params)        | (none)                                    | Callers pass force=false to the three-argument form.
// getOrCreateRepairUnit(cluster, params, force) | GetOrCreateRepairUnit                     | Optional<RepairUnit> → (unit, ok, err). Deviation: a nil IncrementalRepair/SubrangeIncrementalRepair counts as false (Java NPEs on unboxing). A null version ("") skips the gate.
// createRepairUnit                              | createRepairUnit                          | checkArgument → *IllegalArgumentError, turned into (zero, false, nil) by GetOrCreateRepairUnit as Java's catch.
// unitConflicts (@VisibleForTesting)            | UnitConflicts                             | Exported for RGO-31 and the API. checkState → *IllegalStateError{""}.
// conflictingUnits                              | ConflictingUnits                          | Exported for the API.
// identicalUnits                                | IdenticalUnits                            | Exported for the API. Objects.equals on sets → slices.Equal on sorted, de-duplicated slices. Deviation: a nil builder IncrementalRepair/SubrangeIncrementalRepair counts as false (Java NPEs).
// getRepairUnitNodes                            | getRepairUnitNodes                        | Facade error logged, empty set.
// getRepairUnitDatacenters                      | getRepairUnitDatacenters                  | clusterFacade.getDatacenter(Node) → GetDatacenterForNode(core.Node{Hostname}). The first error stops the loop (Java's try wraps it); nodes are visited in sorted order, Java's HashSet order is unspecified.
// ReaperException                               | error                                     | Facade errors propagate unchanged.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
)

// repairUnitServiceLogger is the Java logger name of the code ported from RepairUnitService.
const repairUnitServiceLogger = "io.cassandrareaper.service.RepairUnitService"

var blacklistedStrategies = []string{"TimeWindowCompactionStrategy", "DateTieredCompactionStrategy"}

// RepairUnitService creates repair units and decides which tables a unit repairs.
//
// Java: RepairUnitService
type RepairUnitService struct {
	appCtx        *AppContext
	clusterFacade ClusterFacade
}

// NewRepairUnitService returns a service on appCtx and its ClusterFacade.
//
// Java: RepairUnitService.create
func NewRepairUnitService(appCtx *AppContext) *RepairUnitService {
	return &RepairUnitService{appCtx: appCtx, clusterFacade: appCtx.ClusterFacade}
}

// Java: RepairUnitService.versionCompare
func versionCompare(str1, str2 string) (int, error) {
	c, err := management.VersionCompare(str1, str2)
	if err != nil {
		return 0, &IllegalArgumentError{Message: err.Error()}
	}
	return c, nil
}

// Java: RepairUnitService.isBlackListedCompactionStrategy
func isBlackListedCompactionStrategy(table core.Table) bool {
	strategy := strings.ToLower(table.CompactionStrategy)
	return slices.ContainsFunc(blacklistedStrategies, func(s string) bool {
		return strings.Contains(strategy, strings.ToLower(s))
	})
}

// Java: RepairUnitService.listRepairTables
func listRepairTables(builder core.RepairUnitBuilder, allTables []string) []string {
	// subtract blacklisted tables from all tables (or those explicitly listed)
	from := builder.ColumnFamilies
	if len(from) == 0 {
		from = allTables
	}
	var tables []string
	for _, t := range from {
		if !slices.Contains(builder.BlacklistedTables, t) {
			tables = append(tables, t)
		}
	}
	return sortedSet(tables)
}

// GetOrCreateRepairUnit returns the stored unit matching params, or creates it. A version too
// old for (subrange) incremental repair is an *IllegalArgumentError; a unit that conflicts with
// an existing schedule, unless force, gives ok false and no error.
//
// Java: RepairUnitService.getOrCreateRepairUnit
func (s *RepairUnitService) GetOrCreateRepairUnit(ctx context.Context, cluster core.Cluster, params core.RepairUnitBuilder, force bool) (core.RepairUnit, bool, error) {
	if params.IncrementalRepair != nil && *params.IncrementalRepair {
		version, err := s.clusterFacade.GetCassandraVersion(ctx, cluster)
		if err != nil {
			logging.For(repairUnitServiceLogger).Warn(fmt.Sprintf("unknown version to cluster %s, maybe enabling incremental on 2.0...", cluster.Name), "error", err)
		} else if version != "" {
			c, err := management.VersionCompare(version, "2.1.0")
			if err != nil {
				return core.RepairUnit{}, false, &IllegalArgumentError{Message: err.Error()}
			}
			if c < 0 {
				return core.RepairUnit{}, false, &IllegalArgumentError{Message: "Incremental repair does not work with Cassandra versions before 2.1"}
			}
		}
	}
	if params.SubrangeIncrementalRepair != nil && *params.SubrangeIncrementalRepair {
		version, err := s.clusterFacade.GetCassandraVersion(ctx, cluster)
		if err != nil {
			logging.For(repairUnitServiceLogger).Warn(fmt.Sprintf("unknown version to cluster %s, maybe enabling subrange incremental before 4.0...", cluster.Name), "error", err)
		} else if version != "" {
			c, err := management.VersionCompare(version, "4.0.0")
			if err != nil {
				return core.RepairUnit{}, false, &IllegalArgumentError{Message: err.Error()}
			}
			if c < 0 {
				return core.RepairUnit{}, false, &IllegalArgumentError{Message: "Subrange incremental repair does not work with Cassandra versions before 4.0.0"}
			}
		}
	}
	repairUnit, ok, err := s.appCtx.Storage.RepairUnitDao().FindRepairUnit(ctx, params)
	if err != nil {
		return core.RepairUnit{}, false, err
	}
	if ok {
		return repairUnit, true, nil
	}

	created, err := s.createRepairUnit(ctx, cluster, params, force)
	var iae *IllegalArgumentError
	if errors.As(err, &iae) {
		return core.RepairUnit{}, false, nil
	}
	if err != nil {
		return core.RepairUnit{}, false, err
	}
	return created, true, nil
}

// Java: RepairUnitService.createRepairUnit
func (s *RepairUnitService) createRepairUnit(ctx context.Context, cluster core.Cluster, builder core.RepairUnitBuilder, force bool) (core.RepairUnit, error) {
	if !force {
		conflicts, err := s.UnitConflicts(ctx, cluster, builder)
		if err != nil {
			return core.RepairUnit{}, err
		}
		if conflicts {
			return core.RepairUnit{}, &IllegalArgumentError{
				Message: "unit conflicts with existing in " + builder.ClusterName + ":" + builder.KeyspaceName}
		}
	}
	return s.appCtx.Storage.RepairUnitDao().AddRepairUnit(ctx, builder)
}

// UnitConflicts reports whether builder conflicts with the unit of any schedule on its
// cluster and keyspace.
//
// Java: RepairUnitService.unitConflicts
func (s *RepairUnitService) UnitConflicts(ctx context.Context, cluster core.Cluster, builder core.RepairUnitBuilder) (bool, error) {
	repairSchedules, err := s.appCtx.Storage.RepairScheduleDao().
		GetRepairSchedulesForClusterAndKeyspace(ctx, builder.ClusterName, builder.KeyspaceName)
	if err != nil {
		return false, err
	}
	for _, sched := range repairSchedules {
		repairUnitForSched, err := s.appCtx.Storage.RepairUnitDao().GetRepairUnit(ctx, sched.RepairUnitID)
		if err != nil {
			return false, err
		}
		if repairUnitForSched.ClusterName != builder.ClusterName {
			return false, &IllegalStateError{}
		}
		if repairUnitForSched.KeyspaceName != builder.KeyspaceName {
			return false, &IllegalStateError{}
		}
		conflicting, err := s.ConflictingUnits(ctx, cluster, repairUnitForSched, builder)
		if err != nil {
			return false, err
		}
		if conflicting {
			return true, nil
		}
	}
	return false, nil
}

// ConflictingUnits reports whether unit and builder are equal or would repair a common table.
//
// Java: RepairUnitService.conflictingUnits
func (s *RepairUnitService) ConflictingUnits(ctx context.Context, cluster core.Cluster, unit core.RepairUnit, builder core.RepairUnitBuilder) (bool, error) {
	if unit.With().Equal(builder) {
		return true, nil
	}
	if unit.KeyspaceName != builder.KeyspaceName {
		return false, &IllegalStateError{}
	}
	tables := s.keyspaceTablesIfNeeded(ctx, cluster, unit, builder)

	// a conflict exists if any table is listed to be repaired by both repair units
	builderTables := listRepairTables(builder, tables)
	for _, t := range listRepairTables(unit.With(), tables) {
		if slices.Contains(builderTables, t) {
			return true, nil
		}
	}
	return false, nil
}

// IdenticalUnits reports whether unit and builder repair the same tables, nodes and
// datacenters with the same incremental settings.
//
// Java: RepairUnitService.identicalUnits
func (s *RepairUnitService) IdenticalUnits(ctx context.Context, cluster core.Cluster, unit core.RepairUnit, builder core.RepairUnitBuilder) (bool, error) {
	// if the Builders are equal, everything is the same
	if unit.With().Equal(builder) {
		return true, nil
	}

	// if incremental repair is not the same, the units are not identical
	if unit.IncrementalRepair != (builder.IncrementalRepair != nil && *builder.IncrementalRepair) {
		// incremental repair is not the same
		return false, nil
	}

	if unit.SubrangeIncrementalRepair != (builder.SubrangeIncrementalRepair != nil && *builder.SubrangeIncrementalRepair) {
		// subrange incremental repair is not the same
		return false, nil
	}

	// check the set of tables to be repaired
	if unit.KeyspaceName != builder.KeyspaceName {
		return false, &IllegalStateError{}
	}
	tables := s.keyspaceTablesIfNeeded(ctx, cluster, unit, builder)

	// if the set of tables to repair is not the same, the units are not identical
	if !slices.Equal(listRepairTables(unit.With(), tables), listRepairTables(builder, tables)) {
		// repair tables not the same
		return false, nil
	}

	// if the set of nodes isn't the same, the units are not identical
	unitNodes := s.getRepairUnitNodes(ctx, cluster, unit.With())
	builderNodes := s.getRepairUnitNodes(ctx, cluster, builder)
	if !slices.Equal(unitNodes, builderNodes) {
		// repair unit nodes not the same
		return false, nil
	}

	// if the set of datacenetrrs isn't the same, the units are not identical
	unitDatacenters := s.getRepairUnitDatacenters(ctx, cluster, unit.With(), unitNodes)
	builderDatacenters := s.getRepairUnitDatacenters(ctx, cluster, builder, builderNodes)
	if !slices.Equal(unitDatacenters, builderDatacenters) {
		// repair datacenters not the same
		return false, nil
	}

	// units are effectively identical
	return true, nil
}

// Java: RepairUnitService.getRepairUnitNodes
func (s *RepairUnitService) getRepairUnitNodes(ctx context.Context, cluster core.Cluster, builder core.RepairUnitBuilder) []string {
	if len(builder.Nodes) != 0 {
		return sortedSet(builder.Nodes)
	}
	nodes, err := s.clusterFacade.GetLiveNodes(ctx, cluster)
	if err != nil {
		logging.For(repairUnitServiceLogger).Warn(fmt.Sprintf("Unable to get list of live nodes for cluster %s", cluster.Name))
		return []string{}
	}
	return sortedSet(nodes)
}

// Java: RepairUnitService.getRepairUnitDatacenters
func (s *RepairUnitService) getRepairUnitDatacenters(ctx context.Context, cluster core.Cluster, builder core.RepairUnitBuilder, nodes []string) []string {
	if len(builder.Datacenters) != 0 {
		return sortedSet(builder.Datacenters)
	}
	var datacenters []string
	for _, node := range nodes {
		dc, err := s.clusterFacade.GetDatacenterForNode(ctx, core.Node{Hostname: node})
		if err != nil {
			logging.For(repairUnitServiceLogger).Warn(fmt.Sprintf("Unable to get the list of datacenters for cluster %s", cluster.Name), "error", err)
			break
		}
		datacenters = append(datacenters, dc)
	}
	return sortedSet(datacenters)
}

// keyspaceTablesIfNeeded is Java's shared expression in conflictingUnits and identicalUnits:
// the keyspace's tables when either side lists none, else the empty set.
func (s *RepairUnitService) keyspaceTablesIfNeeded(ctx context.Context, cluster core.Cluster, unit core.RepairUnit, builder core.RepairUnitBuilder) []string {
	if len(unit.ColumnFamilies) == 0 || len(builder.ColumnFamilies) == 0 {
		return s.GetTableNamesForKeyspace(ctx, cluster, unit.KeyspaceName)
	}
	return []string{}
}

// sortedSet returns names sorted and de-duplicated: Java's Set<String>.
func sortedSet(names []string) []string {
	out := slices.Clone(names)
	slices.Sort(out)
	return slices.Compact(out)
}

// GetTablesToRepair applies the blacklist (and, when listing every table of the keyspace, the
// TWCS/DTCS auto-blacklist) and returns the tables the unit repairs.
//
// Java: RepairUnitService.getTablesToRepair
func (s *RepairUnitService) GetTablesToRepair(ctx context.Context, cluster core.Cluster, repairUnit core.RepairUnit) ([]string, error) {
	keyspace := repairUnit.KeyspaceName
	var result []string

	if len(repairUnit.ColumnFamilies) == 0 {
		tables, err := s.clusterFacade.GetTablesForKeyspace(ctx, cluster, keyspace)
		if err != nil {
			return nil, err
		}
		twcsBlacklisted, err := s.FindBlacklistedCompactionStrategyTables(ctx, cluster, tables)
		if err != nil {
			return nil, err
		}
		for _, t := range tables {
			if !slices.Contains(repairUnit.BlacklistedTables, t.Name) && !slices.Contains(twcsBlacklisted, t.Name) {
				result = append(result, t.Name)
			}
		}
	} else {
		// if tables have been specified then don't apply the twcsBlacklisting
		for _, name := range repairUnit.ColumnFamilies {
			if !slices.Contains(repairUnit.BlacklistedTables, name) {
				result = append(result, name)
			}
		}
	}

	if len(repairUnit.BlacklistedTables) != 0 && len(result) == 0 {
		return nil, &IllegalStateError{Message: "Invalid blacklist definition. It filtered out all tables in the keyspace."}
	}
	return sortedSet(result), nil
}

// FindBlacklistedCompactionStrategyTables returns the TWCS and DTCS tables among tables when
// blacklistTwcsTables is on and the cluster runs Cassandra 2.1 or later.
//
// Java: RepairUnitService.findBlacklistedCompactionStrategyTables
func (s *RepairUnitService) FindBlacklistedCompactionStrategyTables(ctx context.Context, clstr core.Cluster, tables []core.Table) ([]string, error) {
	if s.appCtx.Config.BlacklistTwcsTables {
		version, err := s.clusterFacade.GetCassandraVersion(ctx, clstr)
		if err != nil {
			return nil, err
		}
		c, err := versionCompare(version, "2.1")
		if err != nil {
			return nil, err
		}
		if c >= 0 {
			var out []string
			for _, t := range tables {
				if isBlackListedCompactionStrategy(t) {
					out = append(out, t.Name)
				}
			}
			return sortedSet(out), nil
		}
	}
	return []string{}, nil
}

// GetTableNamesForKeyspace returns the keyspace's table names, or none when the facade fails.
//
// Java: RepairUnitService.getTableNamesForKeyspace
func (s *RepairUnitService) GetTableNamesForKeyspace(ctx context.Context, cluster core.Cluster, keyspace string) []string {
	tables, err := s.clusterFacade.GetTablesForKeyspace(ctx, cluster, keyspace)
	if err != nil {
		// Java's message has one placeholder, so the keyspace never renders.
		logging.For(repairUnitServiceLogger).Warn(fmt.Sprintf("unknown table list to cluster %s keyspace", cluster.Name), "error", err)
		return []string{}
	}
	names := make([]string, 0, len(tables))
	for _, t := range tables {
		names = append(names, t.Name)
	}
	return sortedSet(names)
}
