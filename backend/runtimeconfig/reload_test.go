package runtimeconfig

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/egress"
	"github.com/bejix/upstream-ops/backend/identity"
	"github.com/bejix/upstream-ops/backend/scheduler"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

func newReloadManager(t *testing.T) *Manager {
	t.Helper()
	t.Setenv("AUTH_ENABLED", "false")
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	path := filepath.Join(t.TempDir(), "config.yaml")
	cfg := &config.Config{Scheduler: config.SchedulerConfig{Concurrency: 2}}
	require.NoError(t, config.Save(path, cfg))
	factory := func(sc config.SchedulerConfig, pc config.ProxyConfig) *scheduler.Scheduler {
		return scheduler.New(sc, nil, nil, nil, nil, nil, nil, nil, pc, nil, nil, nil, log)
	}
	old := factory(cfg.Scheduler, cfg.Proxy)
	require.NoError(t, old.Start())
	mgr := New(path, "", log, nil, nil, nil, nil, old, cfg.Proxy, cfg.Upstream, factory)
	mgr.SetSchedulerConfig(cfg.Scheduler)
	t.Cleanup(mgr.StopScheduler)
	return mgr
}

func TestCombinedEditRejectsInvalidScheduleWithoutChangingDraftOrRuntime(t *testing.T) {
	m := newReloadManager(t)
	old := m.scheduler
	original, err := os.ReadFile(m.ConfigPath())
	require.NoError(t, err)
	_, err = m.UpdateFile(t.Context(), func(c *config.Config) {
		c.Scheduler.Concurrency = 9
		c.Scheduler.RateCron = "invalid"
	}, true)
	require.ErrorContains(t, err, "register scheduler job rates")
	after, err := os.ReadFile(m.ConfigPath())
	require.NoError(t, err)
	require.Equal(t, original, after)
	require.Same(t, old, m.scheduler)
	require.NoError(t, old.Start())
	require.Equal(t, 2, m.CurrentSchedulerConcurrency())
	entries, err := os.ReadDir(filepath.Dir(m.ConfigPath()))
	require.NoError(t, err)
	require.Len(t, entries, 1, "no orphan candidate")
}

func TestCombinedEditUsesEnvWithoutSavingOverridesAndKeepsDraftSeparate(t *testing.T) {
	m := newReloadManager(t)
	old := m.scheduler
	t.Setenv("SCHEDULER_CONCURRENCY", "8")
	_, err := m.UpdateFile(t.Context(), func(c *config.Config) { c.Scheduler.Concurrency = 3 }, true)
	require.NoError(t, err)
	require.ErrorContains(t, old.Start(), "stopped")
	require.Equal(t, 8, m.CurrentSchedulerConcurrency())
	disk, err := config.LoadFile(m.ConfigPath())
	require.NoError(t, err)
	require.Equal(t, 3, disk.Scheduler.Concurrency)
	running := m.scheduler
	_, err = m.UpdateFile(t.Context(), func(c *config.Config) { c.Scheduler.RateCron = "invalid" }, false)
	require.NoError(t, err)
	_, err = m.ApplyFromFile()
	require.Error(t, err)
	require.Same(t, running, m.scheduler)
	require.NoError(t, running.Start())
}

func TestShutdownWinsDuringPreparationAndRejectsConcurrentEdits(t *testing.T) {
	m := newReloadManager(t)
	original := m.schedulerFactory
	entered, release := make(chan struct{}), make(chan struct{})
	var candidate *scheduler.Scheduler
	m.schedulerFactory = func(sc config.SchedulerConfig, pc config.ProxyConfig) *scheduler.Scheduler {
		candidate = original(sc, pc)
		close(entered)
		<-release
		return candidate
	}
	done := make(chan error, 1)
	go func() {
		_, err := m.UpdateFile(context.Background(), func(c *config.Config) { c.Scheduler.Concurrency = 7 }, true)
		done <- err
	}()
	<-entered
	_, err := m.ApplyFromFile()
	require.ErrorIs(t, err, ErrBusy)
	m.StopScheduler()
	close(release)
	require.Error(t, <-done)
	require.ErrorContains(t, candidate.Start(), "stopped")
	require.Nil(t, m.scheduler)
	require.Equal(t, 2, m.CurrentSchedulerConcurrency())
	disk, err := config.LoadFile(m.ConfigPath())
	require.NoError(t, err)
	require.Equal(t, 2, disk.Scheduler.Concurrency)
	_, err = m.ApplyFromFile()
	require.ErrorContains(t, err, "shutting down")
}

func TestReloadDoesNotOverwriteAnIndependentFileEdit(t *testing.T) {
	m := newReloadManager(t)
	old := m.scheduler
	factory := m.schedulerFactory
	m.schedulerFactory = func(sc config.SchedulerConfig, pc config.ProxyConfig) *scheduler.Scheduler {
		require.NoError(t, config.Save(m.ConfigPath(), &config.Config{App: config.AppConfig{Title: "other writer"}}))
		return factory(sc, pc)
	}
	_, err := m.UpdateFile(t.Context(), func(c *config.Config) { c.App.Title = "stale edit" }, true)
	require.ErrorIs(t, err, ErrBusy)
	cfg, err := config.LoadFile(m.ConfigPath())
	require.NoError(t, err)
	require.Equal(t, "other writer", cfg.App.Title)
	require.Same(t, old, m.scheduler)
	require.NoError(t, old.Start())
}

type reloadStrategy struct{ started, release chan struct{} }

func (s reloadStrategy) EvaluateScheduled(context.Context) error {
	close(s.started)
	<-s.release
	return nil
}

func TestApplyOnlyRechecksClusterLeaseAfterWaitingForIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newReloadManager(t)
		m.scheduler.Stop()
		task := reloadStrategy{started: make(chan struct{}), release: make(chan struct{})}
		old := scheduler.New(config.SchedulerConfig{StrategyCron: "@every 1s"}, nil, nil, nil, nil, nil, nil, nil, config.ProxyConfig{}, nil, nil, task, m.log)
		m.scheduler = old
		require.NoError(t, old.Start())
		defer m.StopScheduler()
		<-task.started
		require.NoError(t, config.Save(m.ConfigPath(), &config.Config{Scheduler: config.SchedulerConfig{Concurrency: 9}}))
		done := make(chan error, 1)
		go func() { _, err := m.ApplyFromFile(); done <- err }()
		synctest.Wait()
		require.Empty(t, done)
		lost := errors.New("cluster lease lost")
		egress.SetClusterLeaseCheck(func(context.Context) error { return lost })
		defer egress.SetClusterLeaseCheck(nil)
		close(task.release)
		require.ErrorIs(t, <-done, lost)
		require.Same(t, old, m.scheduler)
		require.NoError(t, old.Start())
		require.Equal(t, 2, m.CurrentSchedulerConcurrency())
	})
}

func TestBootstrapRolesOnlyWhenEnablingAuth(t *testing.T) {
	m := newReloadManager(t)
	db, err := storage.Open(storage.DBConfig{Driver: storage.DBDriverSQLite, Path: filepath.Join(t.TempDir(), "identity.db")})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	defer sqlDB.Close()
	require.NoError(t, db.AutoMigrate(&storage.User{}, &storage.Role{}))
	require.NoError(t, db.Create(&storage.User{Username: "test-admin", IsSuperAdmin: true}).Error)
	m.identitySvc = identity.NewService(db, m.log)
	m.securitySecret = strings.Repeat("x", 40)
	t.Setenv("AUTH_ENABLED", "true")
	t.Setenv("AUTH_TOKEN_SECRET", "")
	_, err = m.ApplyFromFile()
	require.NoError(t, err)
	require.True(t, m.AuthEnabled())
	var role storage.Role
	require.NoError(t, db.Where("is_builtin = ?", true).First(&role).Error)
	require.NoError(t, db.Model(&role).Update("name", "marker").Error)
	_, err = m.UpdateFile(t.Context(), func(c *config.Config) { c.Scheduler.Concurrency = 6 }, true)
	require.NoError(t, err)
	var after storage.Role
	require.NoError(t, db.First(&after, role.ID).Error)
	require.Equal(t, "marker", after.Name, "an unrelated reload must not rewrite existing built-ins")
}
