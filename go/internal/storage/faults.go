package storage

import "sync/atomic"

// Faults and WithFaults have no Java counterpart in main code: they replace the Mockito
// spy(dao) + doReturn/doThrow that Java tests use to inject DAO failures (for example
// RepairRunnerTopologyChangeFailureTest's lost-LWT cases). Test support only.

// Faults wraps the DAOs a Storage hands out. Each set func receives the real DAO and returns the
// one callers get; a nil func leaves that DAO unwrapped.
//
// To override one method, embed the interface in a small struct and define that method:
//
//	type lostLWT struct{ storage.RepairSegmentDAO }
//	func (lostLWT) UpdateRepairSegment(context.Context, core.RepairSegment) (bool, error) { return false, nil }
//
//	storage.WithFaults(s, storage.Faults{
//		RepairSegmentDao: func(real storage.RepairSegmentDAO) storage.RepairSegmentDAO { return lostLWT{real} },
//	})
type Faults struct {
	ClusterDao        func(ClusterDAO) ClusterDAO
	RepairUnitDao     func(RepairUnitDAO) RepairUnitDAO
	RepairRunDao      func(RepairRunDAO) RepairRunDAO
	RepairScheduleDao func(RepairScheduleDAO) RepairScheduleDAO
	RepairSegmentDao  func(RepairSegmentDAO) RepairSegmentDAO
}

// DAOs are the DAOs that a Storage hands out. Both storages embed it.
type DAOs struct {
	clusters  ClusterDAO
	units     RepairUnitDAO
	runs      RepairRunDAO
	schedules RepairScheduleDAO
	segments  RepairSegmentDAO
	faults    atomic.Pointer[Faults] // WithFaults; nil when none
}

// NewDAOs returns the DAOs of a Storage.
func NewDAOs(clusters ClusterDAO, units RepairUnitDAO, runs RepairRunDAO, schedules RepairScheduleDAO, segments RepairSegmentDAO) *DAOs {
	return &DAOs{clusters: clusters, units: units, runs: runs, schedules: schedules, segments: segments}
}

func (d *DAOs) setFaults(f Faults) { d.faults.Store(&f) }

// ClusterDao returns the cluster DAO.
//
// Java: IStorageDao.getClusterDao
func (d *DAOs) ClusterDao() ClusterDAO {
	if f := d.faults.Load(); f != nil && f.ClusterDao != nil {
		return f.ClusterDao(d.clusters)
	}
	return d.clusters
}

// RepairUnitDao returns the repair unit DAO.
//
// Java: IStorageDao.getRepairUnitDao
func (d *DAOs) RepairUnitDao() RepairUnitDAO {
	if f := d.faults.Load(); f != nil && f.RepairUnitDao != nil {
		return f.RepairUnitDao(d.units)
	}
	return d.units
}

// RepairRunDao returns the repair run DAO.
//
// Java: IStorageDao.getRepairRunDao
func (d *DAOs) RepairRunDao() RepairRunDAO {
	if f := d.faults.Load(); f != nil && f.RepairRunDao != nil {
		return f.RepairRunDao(d.runs)
	}
	return d.runs
}

// RepairScheduleDao returns the repair schedule DAO.
//
// Java: IStorageDao.getRepairScheduleDao
func (d *DAOs) RepairScheduleDao() RepairScheduleDAO {
	if f := d.faults.Load(); f != nil && f.RepairScheduleDao != nil {
		return f.RepairScheduleDao(d.schedules)
	}
	return d.schedules
}

// RepairSegmentDao returns the repair segment DAO.
//
// Java: IStorageDao.getRepairSegmentDao
func (d *DAOs) RepairSegmentDao() RepairSegmentDAO {
	if f := d.faults.Load(); f != nil && f.RepairSegmentDao != nil {
		return f.RepairSegmentDao(d.segments)
	}
	return d.segments
}

// WithFaults installs f on s, replacing any earlier Faults, and returns s. From then on the DAO
// accessors return the wrapped DAOs. DAO-to-DAO calls inside storage (the run DAO writing
// segments, the cluster DAO deleting runs) keep using the real DAOs, as a Java spy on the
// facade's getter leaves the DAOs' own references alone.
func WithFaults[S interface{ setFaults(f Faults) }](s S, f Faults) S {
	s.setFaults(f)
	return s
}
