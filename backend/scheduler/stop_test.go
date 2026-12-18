package scheduler

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/config"
	"github.com/stretchr/testify/require"
)

// stuckHealthService mimics a health collection looping over unreachable
// upstreams: Collect blocks until its context ends, or until release when
// ignoreCancel is set.
type stuckHealthService struct {
	blockingHealthService
	ignoreCancel bool
	ctxErr       chan error
}

func (s *stuckHealthService) Collect(ctx context.Context) error {
	close(s.started)
	if s.ignoreCancel {
		<-s.release
		return nil
	}
	<-ctx.Done()
	s.ctxErr <- ctx.Err()
	return ctx.Err()
}

func newStopTestScheduler(t *testing.T, health healthService, grace, cancelWait time.Duration) *Scheduler {
	t.Helper()
	s := New(
		config.SchedulerConfig{},
		nil, nil, nil, nil, nil, nil, nil, config.ProxyConfig{},
		nil, health, nil,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	s.stopGrace = grace
	s.stopCancelWait = cancelWait
	_, err := s.cron.AddFunc("@every 1s", s.runHealthCollect)
	require.NoError(t, err)
	s.cron.Start()
	return s
}

func waitStarted(t *testing.T, started <-chan struct{}) {
	t.Helper()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "job did not start")
	}
}

func TestStopCancelsRunningJobAfterGrace(t *testing.T) {
	health := &stuckHealthService{
		blockingHealthService: blockingHealthService{started: make(chan struct{})},
		ctxErr:                make(chan error, 1),
	}
	s := newStopTestScheduler(t, health, 50*time.Millisecond, 5*time.Second)
	waitStarted(t, health.started)

	begin := time.Now()
	s.Stop()
	require.Less(t, time.Since(begin), 2*time.Second, "running job should be cancelled")
	select {
	case err := <-health.ctxErr:
		require.ErrorIs(t, err, context.Canceled)
	default:
		require.FailNow(t, "job did not observe cancellation before Stop returned")
	}
}

func TestStopAbandonsJobThatIgnoresCancellation(t *testing.T) {
	health := &stuckHealthService{
		blockingHealthService: blockingHealthService{started: make(chan struct{}), release: make(chan struct{})},
		ignoreCancel:          true,
	}
	defer close(health.release)
	s := newStopTestScheduler(t, health, 50*time.Millisecond, 100*time.Millisecond)
	waitStarted(t, health.started)

	stopped := make(chan struct{})
	go func() {
		s.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "Stop blocked on a job that ignores cancellation")
	}
}

func TestStopIsIdempotentWithoutRunningJobs(t *testing.T) {
	s := New(
		config.SchedulerConfig{},
		nil, nil, nil, nil, nil, nil, nil, config.ProxyConfig{},
		nil, nil, nil,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	require.NoError(t, s.Start())
	begin := time.Now()
	s.Stop()
	s.Stop()
	require.Less(t, time.Since(begin), time.Second)
	require.ErrorIs(t, s.ctx.Err(), context.Canceled)
}
