package scheduler

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bejix/upstream-ops/backend/config"
	"github.com/stretchr/testify/require"
)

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
	// Wait for the test to release this callback after cancellation.
	<-s.release
	return ctx.Err()
}

func newSchedulerForTest(cfg config.SchedulerConfig, health healthService) *Scheduler {
	return New(
		cfg,
		nil, nil, nil, nil, nil, nil, nil, config.ProxyConfig{},
		nil, health, nil,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
}

func TestStopCancelsAndWaitsForRunningJobAfterGrace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		health := &stuckHealthService{
			blockingHealthService: blockingHealthService{started: make(chan struct{}), release: make(chan struct{})},
			ctxErr:                make(chan error, 1),
		}
		s := newSchedulerForTest(config.SchedulerConfig{HealthCollectCron: "@every 1s"}, health)
		publisher := &recordingPublisher{}
		s.SetEventPublisher(publisher)
		require.NoError(t, s.Start())
		defer s.Stop()
		releaseJob := sync.OnceFunc(func() { close(health.release) })
		defer releaseJob()
		<-health.started

		start := time.Now()
		stopped := make(chan struct{})
		go func() {
			s.Stop()
			close(stopped)
		}()
		synctest.Wait()
		require.NoError(t, s.ctx.Err(), "in-flight jobs keep their context during the grace period")
		require.ErrorContains(t, s.Start(), "stopped")

		require.ErrorIs(t, <-health.ctxErr, context.Canceled)
		require.Equal(t, defaultStopGrace, time.Since(start))
		synctest.Wait()
		select {
		case <-stopped:
			t.Fatal("Stop returned while the cancelled job was still running")
		default:
		}
		releaseJob()
		<-stopped
		require.Empty(t, publisher.events, "shutdown cancellation is not a scheduler failure or completion")
	})
}

func TestStopAbandonsJobThatIgnoresCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		health := &stuckHealthService{
			blockingHealthService: blockingHealthService{started: make(chan struct{}), release: make(chan struct{})},
			ignoreCancel:          true,
		}
		defer close(health.release)
		s := newSchedulerForTest(config.SchedulerConfig{HealthCollectCron: "@every 1s"}, health)
		require.NoError(t, s.Start())
		<-health.started

		start := time.Now()
		s.Stop()
		require.Equal(t, defaultStopGrace+defaultStopCancelWait, time.Since(start))
		require.ErrorIs(t, s.ctx.Err(), context.Canceled)
	})
}

func TestStopIsIdempotentWithAndWithoutStart(t *testing.T) {
	for _, start := range []bool{true, false} {
		s := newSchedulerForTest(config.SchedulerConfig{}, nil)
		if start {
			require.NoError(t, s.Start())
		}
		s.Stop()
		s.Stop()
		require.ErrorIs(t, s.ctx.Err(), context.Canceled)
		require.ErrorContains(t, s.Start(), "stopped")
	}
}
