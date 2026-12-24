package api

import (
	"context"
	"errors"
	"time"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
	"github.com/thelastpickle/cassandra-reaper/go/internal/service"
)

// registerResources builds the services the REST resources share and registers their routes,
// as ReaperApplication.run registers each Jersey resource. Java builds a
// ClusterRepairScheduler and a RepairScheduleService per resource; Go builds them once here.
func registerResources(s *Server, app *service.AppContext, schedulingManager *service.SchedulingManager) error {
	switch {
	case app.Config == nil:
		return errors.New("api: Options.App.Config is nil")
	case app.Storage == nil:
		return errors.New("api: Options.App.Storage is nil")
	case app.ClusterFacade == nil:
		return errors.New("api: Options.App.ClusterFacade is nil")
	case app.Clock == nil:
		return errors.New("api: Options.App.Clock is nil")
	case app.RepairManager == nil:
		return errors.New("api: Options.App.RepairManager is nil")
	}
	ctx := context.Background()
	scheduler, err := service.NewClusterRepairScheduler(ctx, app, app.Storage.RepairRunDao())
	if err != nil {
		return err
	}
	scheduleService, err := service.NewRepairScheduleService(ctx, app, app.Storage.RepairRunDao())
	if err != nil {
		return err
	}
	registerClusterResource(s, &clusterResource{
		appCtx:                 app,
		clusterRepairScheduler: scheduler,
		repairScheduleService:  scheduleService,
		logger:                 logging.Named(s.root, clusterResourceLogger),
		exceptions:             s.exceptions,
	})
	registerReaperResource(s, app)
	registerRepairRunResource(s, newRepairRunResource(app, s.root))
	registerRepairScheduleResource(s, &repairScheduleResource{
		appCtx:                app,
		repairUnitService:     service.NewRepairUnitService(app),
		repairScheduleService: scheduleService,
		repairRunService:      service.NewRepairRunService(app, app.Storage.RepairRunDao()),
		repairScheduleDao:     app.Storage.RepairScheduleDao(),
		schedulingManager:     schedulingManager,
		logger:                logging.Named(s.root, repairScheduleResourceLogger),
		exceptions:            s.exceptions,
		location:              time.Local,
	})
	return nil
}
