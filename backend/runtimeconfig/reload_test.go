package runtimeconfig

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/scheduler"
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
