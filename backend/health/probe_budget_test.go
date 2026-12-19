package health

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

func TestProbeBudgetCountsPhysicalGroups(t *testing.T) {
	plan := uint(9)
	base := storage.HealthTarget{ID: 1, ProbePlanID: &plan, UpstreamChannelID: 7, UpstreamKeyID: 8,
		BackfillModel: "model", BackfillAPIFormat: connector.HealthProbeAPIFormatOpenAIChat}
	shared, limited, reasoning := base, base, base
	shared.ID, shared.BackfillProbeGroup = 2, "ignored-for-plan"
	limited.ID, limited.ProbeMaxOutputTokens = 3, 100
	reasoning.ID, reasoning.ProbeReasoningEffort = 4, "high"
	targets := []storage.HealthTarget{base, limited, shared, reasoning}
	groups := groupBackfillProbeTargets(targets)
	require.Len(t, groups, 3)
	require.Equal(t, []storage.HealthTarget{base, shared}, groups[0].targets)
	require.Equal(t, 100, groups[1].key.request.MaxOutputTokens)
	require.Equal(t, "high", groups[2].key.request.ReasoningEffort)
	svc := &Service{}
	settings := storage.HealthSettings{ProbeConcurrency: 2, ProbeTimeoutSeconds: 15}
	require.Zero(t, svc.probeRoundDuration(nil, settings))
	require.Equal(t, 15*time.Second, svc.probeRoundDuration(targets[:3], settings))
	require.Equal(t, 30*time.Second, svc.probeRoundDuration(targets, settings))
}

func TestProbeBudgetPlansWithRemainingSlots(t *testing.T) {
	svc := &Service{repo: openBackfillTestRepo(t)}
	settings := storage.HealthSettings{ProbeConcurrency: 2, ProbeTimeoutSeconds: 15, BackfillIntervalUnknownSeconds: 300}
	now := time.Now().Truncate(time.Second)
	targets := []storage.HealthTarget{{ID: 1}, {ID: 2}}
	for i := range targets {
		target := &targets[i]
		target.AutoBackfillEnabled = true
		target.UpstreamChannelID, target.UpstreamKeyID = 7, 8
		target.BackfillModel, target.BackfillAPIFormat = "model", connector.HealthProbeAPIFormatOpenAIChat
		target.PollIntervalSeconds = 30
		target.EffectiveThresholds.Unknown.StaleAfterSeconds = 300
		require.NoError(t, svc.repo.SaveObservation(&storage.HealthObservation{
			TargetID: target.ID, Source: "upstream", SourceRecordID: "previous", MatchConfidence: "active_probe",
			StartedAt: now, CollectedAt: now, Success: true, ReconcileStatus: "complete",
		}))
	}
	require.Nil(t, svc.reserveProbeSlot(2))
	defer svc.releaseProbeSlot()
	require.Equal(t, 30*time.Second, svc.probeRoundDuration(targets, settings))
	// Expiry minus one poll and two consecutive group timeouts.
	refresh := now.Add(240 * time.Second)
	due, err := svc.dueBackfillTargets(t.Context(), targets, refresh.Add(-time.Nanosecond), settings)
	require.NoError(t, err)
	require.Empty(t, due)
	due, err = svc.dueBackfillTargets(t.Context(), targets, refresh, settings)
	require.NoError(t, err)
	require.Len(t, due, 2)

	require.Nil(t, svc.reserveProbeSlot(2))
	defer svc.releaseProbeSlot()
	require.Zero(t, svc.probeRoundDuration(targets, settings))
	settings.ProbeConcurrency = 1 // A live limit reduction can leave excess calls.
	require.Zero(t, svc.probeRoundDuration(targets, settings))
}

type budgetProbe struct {
	fakeHealthUpstream
	call func() (*connector.HealthProbeResult, error)
}

func (p *budgetProbe) ProbeAPIKey(context.Context, uint, int64, connector.HealthProbeRequest) (*connector.HealthProbeResult, error) {
	return p.call()
}

func TestProbeBudgetPreviousRoundReleaseWakesQueuedGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		old, current := make(chan struct{}), make(chan struct{})
		releaseOld := sync.OnceFunc(func() { close(old) })
		releaseCurrent := sync.OnceFunc(func() { close(current) })
		defer releaseOld()
		defer releaseCurrent()
		var calls atomic.Int32
		svc := &Service{upstream: &budgetProbe{call: func() (*connector.HealthProbeResult, error) {
			if calls.Add(1) == 1 {
				<-old // Ignore cancellation and keep one slot occupied.
			} else {
				<-current
			}
			return &connector.HealthProbeResult{Success: true}, nil
		}}}
		settings := storage.HealthSettings{ProbeConcurrency: 2}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		first := svc.runBackfillProbes(ctx, []storage.HealthTarget{{ID: 1}}, settings)
		synctest.Wait()
		require.EqualValues(t, 1, calls.Load())
		cancel()
		_, ok := <-first
		require.False(t, ok)

		targets := []storage.HealthTarget{{ID: 2}, {ID: 3}, {ID: 4}}
		results := svc.runBackfillProbes(t.Context(), targets, settings)
		synctest.Wait()
		require.EqualValues(t, 2, calls.Load(), "only A fits alongside the prior supplier")
		releaseOld()
		synctest.Wait()
		require.EqualValues(t, 3, calls.Load(), "B must start before A returns, while C stays queued")
		require.EqualValues(t, 2, svc.probesInFlight.Load())
		releaseCurrent()
		var ids []uint
		for result := range results {
			ids = append(ids, result.targets[0].ID)
		}
		require.ElementsMatch(t, []uint{2, 3, 4}, ids)
		require.Zero(t, svc.probesInFlight.Load())
	})
}

func TestProbeBudgetCancelStopsQueueWithoutWaitingForSupplier(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	started, release, returned := make(chan struct{}, 2), make(chan struct{}), make(chan struct{}, 2)
	upstream := &budgetProbe{call: func() (*connector.HealthProbeResult, error) {
		started <- struct{}{}
		<-release // Deliberately ignore cancellation.
		returned <- struct{}{}
		return &connector.HealthProbeResult{Success: true}, nil
	}}
	svc := &Service{upstream: upstream}
	watchdog, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	defer close(release)
	results := svc.runBackfillProbes(ctx, []storage.HealthTarget{{ID: 1}, {ID: 2}}, storage.HealthSettings{ProbeConcurrency: 1})
	select {
	case <-started:
	case <-watchdog.Done():
		t.Fatal("supplier did not start")
	}
	cancel()
	select {
	case _, ok := <-results:
		require.False(t, ok, "no result was delivered before cancellation")
	case <-watchdog.Done():
		t.Fatal("cancelled dispatch waited for the supplier")
	}
	require.Empty(t, started, "queued supplier call escaped cancellation")
	require.Empty(t, returned)
}

func TestProbeBudgetCancellationDoesNotCreateSupplierFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	tokens := int64(7)
	calls := 0
	svc := &Service{upstream: &budgetProbe{call: func() (*connector.HealthProbeResult, error) {
		calls++
		cancel()
		return &connector.HealthProbeResult{StatusCode: 503, PromptTokens: &tokens}, nil
	}}}
	group := groupBackfillProbeTargets([]storage.HealthTarget{{ID: 1, BackfillProbeGroup: "shared"}, {ID: 2, BackfillProbeGroup: "shared"}})[0]
	run := &probeRun{group: group}
	svc.runProbeGroup(ctx, run, time.Minute)
	outcome := *run.latest.Load()
	require.ErrorIs(t, outcome.err, context.Canceled)
	require.True(t, outcome.interrupted)
	require.Len(t, outcome.probes, 1)
	rows := svc.probeObservations(outcome)
	require.Len(t, rows, 2)
	require.NotEmpty(t, rows[0].ProbeRequestID)
	require.Equal(t, rows[0].ProbeRequestID, rows[1].ProbeRequestID)
	for _, row := range rows {
		require.Equal(t, storage.ProbeRetryAttempt, row.MatchConfidence)
		require.Equal(t, &tokens, row.PromptTokens)
	}
	// Already cancelled on entry: no request, invented ID or observation.
	attempts, err := svc.probeWithRetry(ctx, group.targets[0], group.key.request)
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, attempts)
	require.Equal(t, 1, calls)
}

func TestProbeBudgetSuccessfulResponseAtCancellationRemainsFinal(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	svc := &Service{upstream: &budgetProbe{call: func() (*connector.HealthProbeResult, error) {
		cancel()
		return &connector.HealthProbeResult{Success: true, StatusCode: 200}, nil
	}}}
	group := groupBackfillProbeTargets([]storage.HealthTarget{{ID: 1}})[0]
	run := &probeRun{group: group}
	svc.runProbeGroup(ctx, run, time.Minute)
	outcome := *run.latest.Load()
	require.NoError(t, outcome.err)
	rows := svc.probeObservations(outcome)
	require.Len(t, rows, 1)
	require.True(t, rows[0].Success)
	require.Equal(t, "active_probe", rows[0].MatchConfidence)
}

func TestProbeBudgetSharedRetriesChargeOncePerAttempt(t *testing.T) {
	repo := openBackfillTestRepo(t)
	now := time.Now().Truncate(time.Second)
	svc := &Service{repo: repo}
	tokens := int64(7)
	outcome := backfillProbeOutcome{
		targets: []storage.HealthTarget{{ID: 1, UpstreamChannelID: 7}, {ID: 2, UpstreamChannelID: 7}},
		probes: []backfillProbeAttempt{
			{requestID: "first", result: &connector.HealthProbeResult{StartedAt: now, StatusCode: 503, PromptTokens: &tokens}},
			{requestID: "last", result: &connector.HealthProbeResult{StartedAt: now, StatusCode: 200, Success: true, PromptTokens: &tokens}},
		},
	}
	_, err := repo.UpsertObservations(svc.probeObservations(outcome))
	require.NoError(t, err)
	start, end := now.Add(-time.Minute), now.Add(time.Minute)
	for _, target := range outcome.targets {
		rows, err := repo.Observations([]uint{target.ID}, start, end)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.True(t, rows[0].Success)
		require.Equal(t, "last", rows[0].ProbeRequestID)
	}
	physical, err := repo.ProbeConsumptionObservations(start, end)
	require.NoError(t, err)
	require.Len(t, physical, 4)
	total := aggregateProbeConsumptionAggregates(physical, nil, nil).Total
	require.Equal(t, 2, total.RequestCount)
	require.Equal(t, int64(14), total.TotalTokens)
}

func TestProbeBudgetBackfillCancellationKeepsCompletedRetryUsage(t *testing.T) {
	repo := openBackfillTestRepo(t)
	now := time.Now().Truncate(time.Second)
	require.NoError(t, repo.SyncTargets(1, []storage.HealthTarget{
		{DownstreamChannelID: 10, Name: "shared-1", RemoteStatus: 1, UpstreamChannelID: 7, UpstreamKeyID: 8,
			AutoBackfillEnabled: true, BackfillModel: "model", BackfillAPIFormat: connector.HealthProbeAPIFormatOpenAIChat, BackfillProbeGroup: "shared"},
		{DownstreamChannelID: 11, Name: "shared-2", RemoteStatus: 1, UpstreamChannelID: 7, UpstreamKeyID: 8,
			AutoBackfillEnabled: true, BackfillModel: "model", BackfillAPIFormat: connector.HealthProbeAPIFormatOpenAIChat, BackfillProbeGroup: "shared"},
	}, now))
	targets, err := repo.ListTargets(false)
	require.NoError(t, err)
	require.Len(t, targets, 2)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	second, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	tokens := int64(7)
	calls := 0
	svc := &Service{repo: repo, upstream: &budgetProbe{call: func() (*connector.HealthProbeResult, error) {
		calls++
		if calls == 1 {
			return &connector.HealthProbeResult{StartedAt: now, StatusCode: 503, PromptTokens: &tokens}, nil
		}
		close(second)
		<-release
		return &connector.HealthProbeResult{Success: true, StatusCode: 200}, nil
	}}}
	done := make(chan error, 1)
	go func() {
		done <- svc.backfillStaleTargets(ctx, targets, now, storage.HealthSettings{ProbeConcurrency: 1})
	}()
	watchdog, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	select {
	case <-second:
	case err := <-done:
		t.Fatalf("backfill returned before retry: %v", err)
	case <-watchdog.Done():
		t.Fatal("retry never started")
	}
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-watchdog.Done():
		t.Fatal("backfill waited for the blocked retry")
	}

	start, end := now.Add(-time.Minute), now.Add(time.Minute)
	verdicts, err := repo.Observations(storage.SortedTargetIDs(targets), start, end)
	require.NoError(t, err)
	require.Empty(t, verdicts)
	physical, err := repo.ProbeConsumptionObservations(start, end)
	require.NoError(t, err)
	require.Len(t, physical, 2)
	require.Equal(t, physical[0].ProbeRequestID, physical[1].ProbeRequestID)
	total := aggregateProbeConsumptionAggregates(physical, nil, nil).Total
	require.Equal(t, 1, total.RequestCount)
	require.Equal(t, tokens, total.TotalTokens)
}

func TestProbeBudgetReducedLimitWaitsForBothOldCalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		defer close(release)
		var calls atomic.Int32
		svc := &Service{upstream: &budgetProbe{call: func() (*connector.HealthProbeResult, error) {
			if calls.Add(1) <= 2 {
				<-release
			}
			return &connector.HealthProbeResult{Success: true}, nil
		}}}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		first := svc.runBackfillProbes(ctx, []storage.HealthTarget{{ID: 1}, {ID: 2}}, storage.HealthSettings{ProbeConcurrency: 2})
		synctest.Wait()
		require.EqualValues(t, 2, calls.Load())
		cancel()
		_, ok := <-first
		require.False(t, ok)

		for remaining := 2; remaining >= 0; remaining-- {
			if remaining < 2 {
				release <- struct{}{}
				synctest.Wait()
			}
			require.EqualValues(t, remaining, svc.probesInFlight.Load())
			results := svc.runBackfillProbes(t.Context(), []storage.HealthTarget{{ID: 3}}, storage.HealthSettings{ProbeConcurrency: 1})
			_, started := <-results
			require.Equal(t, remaining == 0, started)
		}
		require.EqualValues(t, 3, calls.Load())
	})
}

func TestProbeBudgetCountsBlockedSupplierAcrossRounds(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	var calls atomic.Int32
	svc := &Service{upstream: &budgetProbe{call: func() (*connector.HealthProbeResult, error) {
		if calls.Add(1) == 1 {
			close(started)
			<-release // Outlive the first round.
		}
		return &connector.HealthProbeResult{Success: true, StatusCode: 200}, nil
	}}}
	targets := []storage.HealthTarget{{ID: 1}}
	watchdog, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	ctx, cancel := context.WithCancel(watchdog)
	defer cancel()
	first := svc.runBackfillProbes(ctx, targets, storage.HealthSettings{ProbeConcurrency: 1})
	select {
	case <-started:
	case <-watchdog.Done():
		t.Fatal("supplier did not start")
	}
	cancel()
	count := func(results <-chan backfillProbeOutcome) int {
		t.Helper()
		n := 0
		for {
			select {
			case _, ok := <-results:
				if !ok {
					return n
				}
				n++
			case <-watchdog.Done():
				t.Fatal("round waited for a previous supplier call")
			}
		}
	}
	require.Zero(t, count(first))
	round := func(limit int) int {
		return count(svc.runBackfillProbes(watchdog, targets, storage.HealthSettings{ProbeConcurrency: limit}))
	}
	require.Zero(t, round(1))
	require.EqualValues(t, 1, calls.Load())
	// A larger live limit admits another call even with a single due group.
	require.Equal(t, 1, round(2))
	require.Zero(t, round(1))
	require.EqualValues(t, 2, calls.Load())

	unblock()
	require.Eventually(t, func() bool { return svc.probesInFlight.Load() == 0 }, time.Second, time.Millisecond)
	require.Equal(t, 1, round(1))
	require.EqualValues(t, 3, calls.Load())
}
