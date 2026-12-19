package scheduler

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/monitor"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

type blockingHealthService struct {
	calls   atomic.Int32
	started chan struct{}
	release chan struct{}
}

func (s *blockingHealthService) Collect(context.Context) error {
	if s.calls.Add(1) == 1 {
		close(s.started)
		<-s.release
	}
	return nil
}

func (s *blockingHealthService) CollectProbeUsage(context.Context) error {
	return nil
}

func (s *blockingHealthService) DeleteObservationsBefore(time.Time) (int64, error) {
	return 0, nil
}

func (s *blockingHealthService) DeleteProbeUsageBefore(time.Time) (int64, error) {
	return 0, nil
}

func openTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := storage.Open(storage.DBConfig{
		Driver: storage.DBDriverSQLite,
		Path:   filepath.Join(t.TempDir(), "scheduler-test.db"),
	})
	if err != nil {
		t.Fatalf("open test db: %v", err)
	}
	if err := storage.AutoMigrate(db); err != nil {
		t.Fatalf("auto migrate: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("db handle: %v", err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	return db
}

func TestRunRetentionDeletesAnnouncements(t *testing.T) {
	db := openTestDB(t)
	announcements := storage.NewUpstreamAnnouncements(db)
	notifies := storage.NewNotifications(db)
	monLogs := storage.NewMonitorLogs(db)
	rates := storage.NewRates(db)

	oldTime := time.Now().AddDate(0, 0, -10)
	if _, err := announcements.Sync(1, []storage.UpstreamAnnouncement{{
		ChannelID:   1,
		SourceKey:   "old",
		Content:     "old",
		FirstSeenAt: oldTime,
	}}); err != nil {
		t.Fatalf("sync announcement: %v", err)
	}

	s := New(
		config.SchedulerConfig{
			Retention: config.RetentionConfig{
				AnnouncementsDays: 1,
			},
		},
		&monitor.Service{},
		monLogs,
		rates,
		notifies,
		announcements,
		nil,
		nil,
		config.ProxyConfig{},
		nil,
		nil,
		nil,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)

	s.runRetention(t.Context())

	list, total, err := announcements.ListPage(1, 10)
	if err != nil {
		t.Fatalf("list announcements: %v", err)
	}
	if total != 0 || len(list) != 0 {
		t.Fatalf("announcements not cleaned: total=%d list=%#v", total, list)
	}
}

func TestRunHealthCollectSkipsOverlappingRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		health := &blockingHealthService{
			started: make(chan struct{}),
			release: make(chan struct{}),
		}
		s := newSchedulerForTest(config.SchedulerConfig{HealthCollectCron: "@every 1s"}, health)
		require.NoError(t, s.Start())
		defer s.Stop()
		releaseJob := sync.OnceFunc(func() { close(health.release) })
		defer releaseJob()

		<-health.started
		time.Sleep(3 * time.Second)
		synctest.Wait()
		require.EqualValues(t, 1, health.calls.Load())
		releaseJob()
		synctest.Wait()

		time.Sleep(time.Second)
		synctest.Wait()
		require.EqualValues(t, 2, health.calls.Load(), "a later trigger can run after the first completes")
	})
}
