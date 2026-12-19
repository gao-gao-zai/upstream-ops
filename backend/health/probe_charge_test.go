package health

import (
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

func TestCollectProbeUsageDisplayIDsPreserveMultiplicityAndLegacyCharges(t *testing.T) {
	repo := openBackfillTestRepo(t)
	plan := addProbeUsagePlan(t, repo, 7, 101)
	now := time.Now().UTC().Truncate(time.Second).Add(time.Minute)
	probe := connector.MarginUsageRecord{RemoteID: 1, CreatedAt: now.Add(-time.Minute / 2), ModelName: "m", Quota: 10, PromptTokens: 2}
	result := &connector.MarginUsageResult{Records: []connector.MarginUsageRecord{probe}, QuotaPerUnit: 100}
	fake := &batchProbeUsageFake{}
	fake.fetch = func(uint, connector.ProbeUsageQuery) (map[int64]*connector.MarginUsageResult, error) {
		return map[int64]*connector.MarginUsageResult{101: result}, nil
	}
	svc := NewService(repo, nil, fake, nil)
	svc.clock = func() time.Time { return now }
	// An already deployed collector has stored display position 1.
	require.NoError(t, svc.CollectProbeUsage(t.Context()))
	newer := probe
	newer.CreatedAt = now.Add(-time.Second)
	newer.Quota = 25
	sameSecond := probe
	sameSecond.RemoteID = 2
	probe.RemoteID = 3
	result.DisplayOnlyIDs = true
	result.Records = []connector.MarginUsageRecord{newer, sameSecond, probe}
	for range 2 {
		require.NoError(t, svc.CollectProbeUsage(t.Context()))
		// Unrelated traffic can shift display positions on the next pass.
		for i := range result.Records {
			result.Records[i].RemoteID += 17
		}
	}
	rows, err := repo.ProbeUsageRecords(now.Add(-time.Minute), now)
	require.NoError(t, err)
	require.Len(t, rows, 3)
	require.Equal(t, "7:101:1", rows[0].UsageKey)
	require.Equal(t, 10.0, rows[0].Quota)
	var cost float64
	for _, r := range rows {
		require.NotNil(t, r.ProbePlanID)
		require.Equal(t, plan.ID, *r.ProbePlanID)
		cost += r.ActualCost
	}
	require.InDelta(t, 0.45, cost, 1e-9)
}
