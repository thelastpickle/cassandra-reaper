package storage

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

// WithFaults installs f on s, replacing any earlier Faults, and returns s. From then on the DAO
// accessors return the wrapped DAOs. DAO-to-DAO calls inside storage (the run DAO writing
// segments, the cluster DAO deleting runs) keep using the real DAOs, as a Java spy on the
// facade's getter leaves the DAOs' own references alone.
func WithFaults(s *Storage, f Faults) *Storage {
	s.faults.Store(&f)
	return s
}
