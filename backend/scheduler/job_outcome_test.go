package scheduler

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/monitor"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

type scheduledStrategyFunc func(context.Context) error

func (f scheduledStrategyFunc) EvaluateScheduled(ctx context.Context) error {
	return f(ctx)
}

type scheduledMargin struct {
	marginService
	start, end time.Time
	backfill   bool
}

func (*scheduledMargin) Collect(context.Context) error { return nil }

func (m *scheduledMargin) Settle(_ context.Context, start, end time.Time, backfill bool) error {
	m.start, m.end, m.backfill = start, end, backfill
	return nil
}

func (*scheduledMargin) Reconcile(context.Context) error { return errors.New("reconcile failed") }

func TestSchedulerOutcomesPersistOncePerRun(t *testing.T) {
	db := openTestDB(t)
	health := &blockingHealthService{started: make(chan struct{}), release: make(chan struct{})}
	close(health.release)
	s := newSchedulerForTest(config.SchedulerConfig{}, health)
	defer s.Stop()
	bus := eventbus.New(storage.NewEvents(db), s.log)
	s.SetEventPublisher(bus)
	s.monitor = monitor.NewService(storage.NewChannels(db), nil, nil, nil, nil, nil, s.log)
	s.monitor.SetEventPublisher(bus)
	margin := &scheduledMargin{}
	s.margin = margin
	s.strategy = scheduledStrategyFunc(func(context.Context) error { return errors.New("evaluation failed") })
	s.SetTemporaryGroupRatioService(&scriptedTemporaryRatios{results: []error{nil, nil}})

	cases := []struct {
		run                   func(context.Context)
		job, summary, failure string
	}{
		{s.runBalance, "balance", "余额监控任务完成", ""},
		{s.runRates, "rates", "倍率监控任务完成", ""},
		{s.runHealthCollect, "health_collect", "渠道健康采集任务完成", ""},
		{s.runHealthProbeUsageCollect, "health_probe_usage_collect", "探测消费采集任务完成", ""},
		{s.runMarginCollect, "margin_collect", "利润采集任务完成", ""},
		{s.runMarginSettle, "margin_settle", "利润结算任务完成", ""},
		{s.runMarginReconcile, "margin_reconcile", "利润对账任务失败", "reconcile failed"},
		{s.runStrategy, "strategy", "策略评估任务失败", "evaluation failed"},
		{s.runTemporaryGroupRatios, "temporary_group_ratios", "临时分组倍率检查完成", ""},
	}
	for _, tc := range cases {
		s.wrapJob(scheduledJob{name: tc.job, run: tc.run})()
	}
	s.runTemporaryGroupRatios(s.ctx) // repeated success is intentionally quiet
	require.Equal(t, time.Hour, margin.end.Sub(margin.start))
	require.Equal(t, margin.end.Truncate(time.Hour), margin.end)
	require.False(t, margin.backfill)

	events, err := bus.Replay(0, 0, 100)
	require.NoError(t, err)
	var schedulerEvents []eventbus.Event
	var scans []string
	for _, event := range events {
		if event.Source == "monitor" {
			require.Equal(t, "monitor.scan.completed", event.Type)
			scans = append(scans, event.Data["job"].(string))
			continue
		}
		require.Equal(t, "scheduler", event.Source)
		schedulerEvents = append(schedulerEvents, event)
	}
	require.Equal(t, []string{"balance", "rates"}, scans)
	require.Len(t, schedulerEvents, len(cases))
	for i, tc := range cases {
		event := schedulerEvents[i]
		require.Equal(t, tc.job, event.Data["job"])
		require.Equal(t, tc.summary, event.Summary)
		require.Contains(t, event.Data, "duration_ms")
		require.GreaterOrEqual(t, event.Data["duration_ms"].(float64), 0.0)
		if tc.failure == "" {
			require.Equal(t, "scheduler.job.completed", event.Type)
			require.Equal(t, eventbus.SeverityInfo, event.Severity)
			require.NotContains(t, event.Data, "error")
		} else {
			require.Equal(t, "scheduler.job.failed", event.Type)
			require.Equal(t, eventbus.SeverityError, event.Severity)
			require.Equal(t, tc.failure, event.Data["error"])
		}
	}
}

func TestSchedulerReportsElapsedTimeThroughCallbackReturn(t *testing.T) {
	for _, tc := range []struct {
		name      string
		timeout   time.Duration
		err       error
		wantError string
	}{
		{"completed", 0, nil, ""},
		{"failed", 0, errors.New("service error"), "service error"},
		{"late success", time.Second, nil, context.DeadlineExceeded.Error()},
		{"late error preserves detail", time.Second, errors.New("specific error"), "specific error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := newSchedulerForTest(config.SchedulerConfig{}, nil)
				defer s.Stop()
				p := &recordingPublisher{}
				s.SetEventPublisher(p)
				s.strategy = scheduledStrategyFunc(func(ctx context.Context) error {
					time.Sleep(1500 * time.Millisecond)
					require.Empty(t, p.events, "no early timeout publication")
					return tc.err
				})
				s.wrapJob(scheduledJob{name: "strategy", timeout: tc.timeout, run: s.runStrategy})()
				require.Len(t, p.events, 1)
				event := p.events[0]
				require.Equal(t, int64(1500), event.Data["duration_ms"])
				if tc.wantError == "" {
					require.Equal(t, "scheduler.job.completed", event.Type)
				} else {
					require.Equal(t, "scheduler.job.failed", event.Type)
					require.Equal(t, tc.wantError, event.Data["error"])
				}
			})
		})
	}
}

func TestSchedulerStopSuppressesLateServiceResults(t *testing.T) {
	for _, result := range []error{nil, context.Canceled, errors.New("late failure")} {
		s := newSchedulerForTest(config.SchedulerConfig{}, nil)
		p := &recordingPublisher{}
		s.SetEventPublisher(p)
		s.strategy = scheduledStrategyFunc(func(ctx context.Context) error {
			s.Stop()
			require.ErrorIs(t, ctx.Err(), context.Canceled)
			return result
		})
		s.wrapJob(scheduledJob{name: "strategy", run: s.runStrategy})()
		require.Empty(t, p.events)
	}
}
