package scheduler

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bejix/upstream-ops/backend/config"
	"github.com/stretchr/testify/require"
)

func TestStartRetriesWithoutPartialRegistration(t *testing.T) {
	s := newSchedulerForTest(config.SchedulerConfig{
		BalanceCron:       "@every 1h",
		RateCron:          "invalid",
		HealthCollectCron: "ignored because health is unavailable",
	}, nil)
	defer s.Stop()
	require.ErrorContains(t, s.Start(), "register scheduler job rates")
	require.Nil(t, s.cron)
	require.NoError(t, s.ctx.Err())

	s.cfg.RateCron = "@every 1h"
	require.NoError(t, s.Start())
	require.Len(t, s.cron.Entries(), 2)
}

func TestConcurrentStartRegistersEachJobOnce(t *testing.T) {
	s := newSchedulerForTest(config.SchedulerConfig{
		BalanceCron: "@every 1h",
		RateCron:    "@every 1h",
	}, nil)
	defer s.Stop()

	const callers = 8
	start := make(chan struct{})
	errs := make(chan error, callers)
	for range callers {
		go func() {
			<-start
			errs <- s.Start()
		}()
	}
	close(start)
	for range callers {
		require.NoError(t, <-errs)
	}
	require.Len(t, s.cron.Entries(), 2)
}

type temporaryRatioFunc func(context.Context) error

func (f temporaryRatioFunc) EvaluateTemporaryGroupRatios(ctx context.Context) error {
	return f(ctx)
}

func TestTemporaryRatiosDeadlineKeepsOverlapGuardUntilRunReturns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newSchedulerForTest(config.SchedulerConfig{}, nil)
		publisher := &recordingPublisher{}
		s.SetEventPublisher(publisher)
		contexts := make(chan context.Context, 4)
		release := make(chan struct{})
		releaseJob := sync.OnceFunc(func() { close(release) })
		s.SetTemporaryGroupRatioService(temporaryRatioFunc(func(ctx context.Context) error {
			contexts <- ctx
			<-ctx.Done()
			<-release
			return nil
		}))

		require.NoError(t, s.Start())
		defer s.Stop()
		defer releaseJob()
		ctx := <-contexts
		deadline, ok := ctx.Deadline()
		require.True(t, ok)
		require.Equal(t, 25*time.Second, time.Until(deadline))
		<-ctx.Done()
		require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
		require.NoError(t, s.ctx.Err(), "job deadline leaves the scheduler running")

		// The next cron trigger is five seconds after the first run's deadline.
		time.Sleep(5 * time.Second)
		synctest.Wait()
		require.Empty(t, contexts, "timed-out callback still holds the overlap guard")
		releaseJob()
		synctest.Wait()
		require.Len(t, publisher.events, 1)
		require.Equal(t, "scheduler.job.failed", publisher.events[0].Type)
		require.Equal(t, context.DeadlineExceeded.Error(), publisher.events[0].Data["error"])
	})
}
