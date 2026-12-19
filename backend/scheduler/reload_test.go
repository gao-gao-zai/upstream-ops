package scheduler

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/stretchr/testify/require"
)

type blockedPublisher struct {
	started, release chan struct{}
	recordingPublisher
}

func (p *blockedPublisher) Publish(ctx context.Context, event eventbus.Event) error {
	close(p.started)
	<-p.release
	return p.recordingPublisher.Publish(ctx, event)
}

func TestHandoffWaitsThroughEventDelivery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := config.SchedulerConfig{HealthCollectCron: "@every 1s"}
		health := &blockingHealthService{started: make(chan struct{}), release: make(chan struct{})}
		close(health.release)
		old, next := newSchedulerForTest(cfg, health), newSchedulerForTest(cfg, health)
		pub := &blockedPublisher{started: make(chan struct{}), release: make(chan struct{})}
		release := sync.OnceFunc(func() { close(pub.release) })
		old.SetEventPublisher(pub)
		require.NoError(t, old.Start())
		defer old.Stop()
		defer next.Stop()
		defer release()
		<-pub.started
		result := make(chan error, 1)
		go func() { result <- next.StartReplacing(context.Background(), old, nil, nil) }()
		time.Sleep(2 * time.Second)
		synctest.Wait()
		require.Empty(t, result)
		require.EqualValues(t, 1, health.calls.Load())
		release()
		require.NoError(t, <-result)
		require.Len(t, pub.events, 1)
		require.ErrorIs(t, old.ctx.Err(), context.Canceled)
		time.Sleep(time.Second)
		synctest.Wait()
		require.EqualValues(t, 2, health.calls.Load(), "only the new scheduler may run")
	})
}

func TestHandoffBusyLeavesOldJobsLiveAndCanRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		health := &blockingHealthService{started: make(chan struct{}), release: make(chan struct{})}
		old := newSchedulerForTest(config.SchedulerConfig{HealthCollectCron: "@every 1s", HealthProbeUsageCron: "@every 1s"}, health)
		pub := &recordingPublisher{}
		old.SetEventPublisher(pub)
		next := newSchedulerForTest(config.SchedulerConfig{}, nil)
		require.NoError(t, old.Start())
		defer old.Stop()
		defer next.Stop()
		release := sync.OnceFunc(func() { close(health.release) })
		defer release()
		<-health.started
		start := time.Now()
		err := next.StartReplacing(context.Background(), old, nil, func() error { t.Fatal("committed during active job"); return nil })
		require.ErrorIs(t, err, ErrBusy)
		require.Equal(t, 5*time.Second, time.Since(start))
		require.Nil(t, next.cron)
		require.NoError(t, old.ctx.Err())
		synctest.Wait()
		require.GreaterOrEqual(t, len(pub.events), 5, "unrelated cron ticks continue during the wait")
		release()
		synctest.Wait()
		denied := errors.New("commit denied")
		require.ErrorIs(t, next.StartReplacing(context.Background(), old, nil, func() error { return denied }), denied)
		require.NoError(t, old.Start())
		require.Nil(t, next.cron)
		require.NoError(t, next.StartReplacing(context.Background(), old, nil, nil))
		require.ErrorContains(t, old.Start(), "stopped")
	})
}

func TestHandoffRechecksAdmissionAfterSlowPreparation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		health := &blockingHealthService{started: make(chan struct{}), release: make(chan struct{})}
		old := newSchedulerForTest(config.SchedulerConfig{HealthCollectCron: "@every 1s"}, health)
		next := newSchedulerForTest(config.SchedulerConfig{}, nil)
		require.NoError(t, old.Start())
		defer old.Stop()
		defer next.Stop()
		defer close(health.release)
		err := next.StartReplacing(context.Background(), old, func() error {
			<-health.started
			return nil
		}, func() error { t.Fatal("commit while busy"); return nil })
		require.ErrorIs(t, err, ErrBusy)
		require.Nil(t, next.cron)
		require.NoError(t, old.ctx.Err())
	})
}
