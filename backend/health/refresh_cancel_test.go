package health

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestRefreshCancellationDrainsCompletedProbeGroups(t *testing.T) {
	repo, db := openBackfillTestRepoWithDB(t)
	targets := make([]storage.HealthTarget, 3)
	for i := range targets {
		plan := addProbeUsagePlan(t, repo, 7, int64(101+i))
		targets[i] = storage.HealthTarget{
			ID: uint(i + 1), DownstreamID: 1, DownstreamChannelID: int64(10 + i),
			Name: plan.Name, Enabled: true, RemoteStatus: 1, ProbePlanID: &plan.ID,
		}
	}
	require.NoError(t, db.Create(&targets).Error)
	now := time.Now().UTC().Truncate(time.Second).Add(time.Minute)
	watchdog, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	ctx, cancel := context.WithCancel(watchdog)
	defer cancel()

	// With one slot the dispatcher cannot start group three until both
	// completed results have been sent. Keep that third call outstanding.
	thirdStarted, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	var calls atomic.Int32
	upstream := &budgetProbe{call: func() (*connector.HealthProbeResult, error) {
		n := calls.Add(1)
		if n == 3 {
			close(thirdStarted)
			select {
			case <-release:
			case <-watchdog.Done():
			}
			return nil, context.Canceled
		}
		tokens := int64(n) * 10
		return &connector.HealthProbeResult{Success: true, StatusCode: 200, StartedAt: now, PromptTokens: &tokens}, nil
	}}
	svc := NewService(repo, nil, upstream, nil)
	svc.clock = func() time.Time { return now }

	// This target read starts the first refresh after the first upsert.
	// Cancel while the second completed result is still in the channel.
	canceledDuringRefresh := false
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:cancel-first-refresh", func(tx *gorm.DB) {
		if tx.Statement.Table != "health_targets" || canceledDuringRefresh {
			return
		}
		select {
		case <-thirdStarted:
			canceledDuringRefresh = true
			cancel()
		case <-watchdog.Done():
			t.Fatal("third probe never started")
		}
	}))
	err := svc.backfillStaleTargets(ctx, targets, now, storage.HealthSettings{ProbeConcurrency: 1})
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, canceledDuringRefresh)

	// Actual charges arrive independently. Each completed plan must still
	// have its physical request and tokens alongside the supplier charge.
	usage := &fakeProbeUsageUpstream{results: map[int64]*connector.MarginUsageResult{
		101: {QuotaPerUnit: 100, Records: []connector.MarginUsageRecord{{RemoteID: 1, CreatedAt: now, Quota: 25}}},
		102: {QuotaPerUnit: 100, Records: []connector.MarginUsageRecord{{RemoteID: 2, CreatedAt: now, Quota: 50}}},
	}}
	reader := NewService(repo, nil, usage, nil)
	reader.clock = func() time.Time { return now.Add(time.Minute) }
	require.NoError(t, reader.CollectProbeUsage(t.Context()))
	overview, err := reader.OverviewContext(t.Context(), now.Add(-time.Minute), now.Add(time.Minute))
	require.NoError(t, err)
	consumption := overview.ProbeConsumption
	require.Len(t, consumption.Plans, 2)
	for i, plan := range consumption.Plans {
		require.Equal(t, targets[i].ProbePlanID, plan.ProbePlanID)
		require.Equal(t, 1, plan.RequestCount)
		require.Equal(t, 1, plan.SuccessCount)
		require.Equal(t, int64(i+1)*10, plan.TotalTokens)
		require.Equal(t, 1, plan.UsageRecordCount)
		require.Equal(t, float64(i+1)*0.25, plan.ActualCost)
	}
}
