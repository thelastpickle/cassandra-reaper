package service

// Java member                                   | Go member                                 | Notes
// LOG                                           | slog.Default()                            | Messages render the same text as Java's SLF4J output; the exception goes in an "error" attribute.
// BLACKLISTED_STRATEGEIS                        | blacklistedStrategies                     |
// context, clusterFacade                        | appCtx, clusterFacade                     | clusterFacade is read from appCtx once, as Java's supplier.get() in the constructor.
// create(context)                               | NewRepairUnitService                      |
// create(context, supplier) (@VisibleForTesting)| (none)                                    | Tests set AppContext.ClusterFacade before NewRepairUnitService.
// versionCompare (driver Version.parse)         | versionCompare                            | management.VersionCompare; an unparseable or null ("") version is an *IllegalArgumentError, as Version.parse throws IllegalArgumentException.
// isBlackListedCompactionStrategy               | isBlackListedCompactionStrategy           |
// findBlacklistedCompactionStrategyTables       | FindBlacklistedCompactionStrategyTables   | Sets become sorted, de-duplicated []string throughout.
// getTablesToRepair                             | GetTablesToRepair                         | Exported: RGO-22 and the API call it. checkState → *IllegalStateError with Java's message.
// getTableNamesForKeyspace                      | GetTableNamesForKeyspace                  | Facade errors logged and swallowed (empty set), as in Java.
// ReaperException                               | error                                     | Facade errors propagate unchanged.

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/thelastpickle/cassandra-reaper/go/internal/core"
	"github.com/thelastpickle/cassandra-reaper/go/internal/management"
)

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
		slog.Default().Warn(fmt.Sprintf("unknown table list to cluster %s keyspace", cluster.Name), "error", err)
		return []string{}
	}
	names := make([]string, 0, len(tables))
	for _, t := range tables {
		names = append(names, t.Name)
	}
	return sortedSet(names)
}
