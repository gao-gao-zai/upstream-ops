package health

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

type batchProbeUsageFake struct {
	fakeProbeUsageUpstream
	fetch func(uint, connector.ProbeUsageQuery) (map[int64]*connector.MarginUsageResult, error)
}

func (f *batchProbeUsageFake) GetProbeUsageByKey(_ context.Context, channelID uint, query connector.ProbeUsageQuery) (map[int64]*connector.MarginUsageResult, error) {
	return f.fetch(channelID, query)
}

type guardedProbeUsageFake struct {
	batchProbeUsageFake
	fetchKey func(uint, string, connector.MarginUsageQuery) (*connector.MarginUsageResult, error)
}

func (f *guardedProbeUsageFake) GetProbeUsageForKey(_ context.Context, channelID uint, version string, query connector.MarginUsageQuery) (*connector.MarginUsageResult, error) {
	return f.fetchKey(channelID, version, query)
}

func addProbeUsagePlan(t *testing.T, repo *storage.Health, channelID uint, keyID int64) *storage.HealthProbePlan {
	t.Helper()
	plan, err := repo.CreateProbePlan(storage.HealthProbePlan{
		Name: fmt.Sprintf("dedicated-%d-%d", channelID, keyID), Enabled: true, ProbeOnly: true,
		UpstreamChannelID: channelID, UpstreamKeyID: keyID,
		Model: "fixture", APIFormat: connector.HealthProbeAPIFormatOpenAIChat,
	})
	require.NoError(t, err)
	return plan
}

func TestCollectProbeUsageBatchesByAccountAndFiltersUnrequestedKeys(t *testing.T) {
	repo, db := openBackfillTestRepoWithDB(t)
	plans := []*storage.HealthProbePlan{
		addProbeUsagePlan(t, repo, 7, 101),
		addProbeUsagePlan(t, repo, 7, 102),
		addProbeUsagePlan(t, repo, 8, 101),
	}
	addProbeUsagePlan(t, repo, 7, 103)
	require.NoError(t, db.Model(&storage.HealthProbeKey{}).Where("upstream_key_id = ?", 103).Update("account_version", "old").Error)
	_, err := repo.CreateProbePlan(storage.HealthProbePlan{
		Name: "business", Enabled: true, ProbeOnly: false,
		UpstreamChannelID: 7, UpstreamKeyID: 105,
		Model: "fixture", APIFormat: connector.HealthProbeAPIFormatOpenAIChat,
	})
	require.NoError(t, err)

	now := time.Now().UTC().Truncate(time.Second).Add(time.Minute)
	item := connector.MarginUsageRecord{RemoteID: 1, CreatedAt: now.Add(-time.Second), Quota: 10}
	var calls []uint
	upstream := &batchProbeUsageFake{}
	upstream.fetch = func(channelID uint, query connector.ProbeUsageQuery) (map[int64]*connector.MarginUsageResult, error) {
		calls = append(calls, channelID)
		require.Equal(t, now, query.End)
		require.Equal(t, now.Add(-probeUsageLookback), query.Start)
		var account storage.Channel
		require.NoError(t, db.First(&account, channelID).Error)
		require.Equal(t, storage.ProbeAccountVersion(&account), query.AccountVersion)
		if channelID == 7 {
			require.Equal(t, []int64{101, 102}, query.KeyIDs)
		} else {
			require.Equal(t, []int64{101}, query.KeyIDs)
		}
		result := &connector.MarginUsageResult{QuotaPerUnit: 100, Records: []connector.MarginUsageRecord{item, item}}
		return map[int64]*connector.MarginUsageResult{101: result, 102: result, 103: result, 105: result}, nil
	}
	svc := NewService(repo, nil, upstream, nil)
	svc.clock = func() time.Time { return now }
	for range 2 {
		require.NoError(t, svc.CollectProbeUsage(t.Context()))
	}
	require.Equal(t, []uint{7, 8, 7, 8}, calls)
	require.Empty(t, upstream.usageCalls())
	rows, err := repo.ProbeUsageRecords(now.Add(-time.Minute), now)
	require.NoError(t, err)
	require.Len(t, rows, len(plans))
	for i, plan := range plans {
		require.Equal(t, plan.UpstreamChannelID, rows[i].UpstreamChannelID)
		require.Equal(t, plan.UpstreamKeyID, rows[i].UpstreamKeyID)
		require.Equal(t, &plan.ID, rows[i].ProbePlanID)
		require.InDelta(t, 0.1, rows[i].ActualCost, 1e-9)
	}
}

func TestCollectProbeUsageFallsBackOnlyWhenUnsupported(t *testing.T) {
	repo := openBackfillTestRepo(t)
	addProbeUsagePlan(t, repo, 7, 101)
	addProbeUsagePlan(t, repo, 7, 102)
	addProbeUsagePlan(t, repo, 8, 201)
	plan := addProbeUsagePlan(t, repo, 8, 202)

	upstream := &guardedProbeUsageFake{}
	var calls []uint
	var keyCalls []int64
	var expected connector.ProbeUsageQuery
	usedAt := time.Now().UTC().Truncate(time.Second).Add(5 * time.Second)
	result := &connector.MarginUsageResult{QuotaPerUnit: 10, Records: []connector.MarginUsageRecord{{CreatedAt: usedAt, Quota: 1}}}
	upstream.fetch = func(channelID uint, query connector.ProbeUsageQuery) (map[int64]*connector.MarginUsageResult, error) {
		calls = append(calls, channelID)
		if channelID == 7 {
			return map[int64]*connector.MarginUsageResult{101: result}, errors.New("second page failed")
		}
		expected = query
		return nil, fmt.Errorf("provider: %w", connector.ErrProbeUsageBatchUnsupported)
	}
	upstream.fetchKey = func(channelID uint, version string, query connector.MarginUsageQuery) (*connector.MarginUsageResult, error) {
		require.EqualValues(t, 8, channelID)
		require.Equal(t, expected.AccountVersion, version)
		require.Equal(t, expected.Start, query.Start)
		require.Equal(t, expected.End, query.End)
		keyCalls = append(keyCalls, query.KeyID)
		if query.KeyID == 201 {
			return nil, errors.New("one key unavailable")
		}
		return result, nil
	}
	svc := NewService(repo, nil, upstream, nil)
	svc.clock = func() time.Time { return usedAt.Add(time.Minute) }
	require.NoError(t, svc.CollectProbeUsage(t.Context()))
	require.Equal(t, []uint{7, 8}, calls)
	require.Equal(t, []int64{201, 202}, keyCalls)
	require.Empty(t, upstream.usageCalls())
	rows, err := repo.ProbeUsageRecords(usedAt.Add(-time.Minute), svc.now())
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, &plan.ID, rows[0].ProbePlanID)
}

func TestCollectProbeUsageRechecksIdentityAfterFetch(t *testing.T) {
	repo, db := openBackfillTestRepoWithDB(t)
	addProbeUsagePlan(t, repo, 7, 101)
	addProbeUsagePlan(t, repo, 8, 101)
	unchanged := addProbeUsagePlan(t, repo, 8, 102)
	now := time.Now().UTC().Truncate(time.Second).Add(time.Minute)
	upstream := &batchProbeUsageFake{}
	upstream.fetch = func(channelID uint, _ connector.ProbeUsageQuery) (map[int64]*connector.MarginUsageResult, error) {
		if channelID == 7 {
			require.NoError(t, db.Model(&storage.Channel{}).Where("id = ?", 7).Update("probe_identity_epoch", 1).Error)
		} else {
			require.NoError(t, db.Model(&storage.HealthProbeKey{}).Where("upstream_channel_id = ? AND upstream_key_id = ?", 8, 101).
				Update("account_version", "replaced").Error)
			addProbeUsagePlan(t, repo, 8, 103)
		}
		result := &connector.MarginUsageResult{QuotaPerUnit: 1, Records: []connector.MarginUsageRecord{{CreatedAt: now.Add(-time.Second), Quota: 10}}}
		return map[int64]*connector.MarginUsageResult{101: result, 102: result, 103: result}, nil
	}
	svc := NewService(repo, nil, upstream, nil)
	svc.clock = func() time.Time { return now }
	require.NoError(t, svc.CollectProbeUsage(t.Context()))
	rows, err := repo.ProbeUsageRecords(now.Add(-time.Minute), now)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, &unchanged.ID, rows[0].ProbePlanID)
}

func TestCollectProbeUsageCancellationStopsDispatch(t *testing.T) {
	repo := openBackfillTestRepo(t)
	addProbeUsagePlan(t, repo, 7, 101)
	addProbeUsagePlan(t, repo, 8, 102)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	upstream := &batchProbeUsageFake{}
	var calls []uint
	upstream.fetch = func(channelID uint, _ connector.ProbeUsageQuery) (map[int64]*connector.MarginUsageResult, error) {
		calls = append(calls, channelID)
		cancel()
		return nil, connector.ErrProbeUsageBatchUnsupported
	}
	svc := NewService(repo, nil, upstream, nil)
	require.ErrorIs(t, svc.CollectProbeUsage(ctx), context.Canceled)
	require.Equal(t, []uint{7}, calls)
	require.Empty(t, upstream.usageCalls())
}

func TestCollectProbeUsageRetainsReleasedCostsAcrossReuse(t *testing.T) {
	repo, db := openBackfillTestRepoWithDB(t)
	old := addProbeUsagePlan(t, repo, 7, 101)
	require.NoError(t, repo.DeleteProbePlan(old.ID))
	expired := addProbeUsagePlan(t, repo, 7, 102)
	require.NoError(t, repo.DeleteProbePlan(expired.ID))
	keys, err := repo.ListProbeKeys()
	require.NoError(t, err)
	require.Len(t, keys, 2)
	now := time.Now().UTC().Truncate(time.Second)
	released := now.Add(-time.Minute).Add(300 * time.Millisecond)
	registered := released.Add(-time.Minute)
	require.NoError(t, db.Model(&storage.HealthProbeKey{}).Where("id = ?", keys[0].ID).
		Updates(map[string]any{"created_at": registered, "released_at": released}).Error)
	require.NoError(t, db.Model(&storage.HealthProbeKeyAssignment{}).Where("probe_key_id = ?", keys[0].ID).
		Updates(map[string]any{"valid_from": registered, "valid_until": released}).Error)
	require.NoError(t, db.Model(&storage.HealthProbeKey{}).Where("id = ?", keys[1].ID).
		Update("released_at", now.Add(-probeUsageLookback-time.Second)).Error)

	upstream := &batchProbeUsageFake{}
	items := []connector.MarginUsageRecord{
		{RemoteID: 10, CreatedAt: released.Add(-time.Second), Quota: 1},
		{RemoteID: 11, CreatedAt: released, Quota: 2},
	}
	upstream.fetch = func(channelID uint, query connector.ProbeUsageQuery) (map[int64]*connector.MarginUsageResult, error) {
		require.Equal(t, []int64{101}, query.KeyIDs)
		return map[int64]*connector.MarginUsageResult{101: {QuotaPerUnit: 1, Records: items}}, nil
	}
	svc := NewService(repo, nil, upstream, nil)
	svc.clock = func() time.Time { return now }
	require.NoError(t, svc.CollectProbeUsage(t.Context()))
	rows, err := repo.ProbeUsageRecords(registered, now)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.Equal(t, &old.ID, rows[0].ProbePlanID)
	require.Nil(t, rows[1].ProbePlanID)

	current := addProbeUsagePlan(t, repo, 7, 101)
	reused := released.Add(20 * time.Second)
	require.NoError(t, db.Model(&storage.HealthProbeKeyAssignment{}).Where("plan_id = ?", current.ID).Update("valid_from", reused).Error)
	items = append(items, connector.MarginUsageRecord{RemoteID: 12, CreatedAt: reused, Quota: 3})
	require.NoError(t, svc.CollectProbeUsage(t.Context()))
	rows, err = repo.ProbeUsageRecords(registered, now)
	require.NoError(t, err)
	require.Len(t, rows, 3)
	require.Equal(t, &old.ID, rows[0].ProbePlanID)
	require.Nil(t, rows[1].ProbePlanID)
	require.Equal(t, &current.ID, rows[2].ProbePlanID)
}

func TestProbeUsageRecordsDeduplicateBeforeUpsert(t *testing.T) {
	end := time.Now().UTC().Truncate(time.Second)
	start := end.Add(-probeUsageLookback)
	key := storage.HealthProbeKey{UpstreamChannelID: 7, UpstreamKeyID: 101, CreatedAt: start.Add(-time.Minute)}
	first := connector.MarginUsageRecord{RemoteID: 20, CreatedAt: start, Quota: 100}
	anonymous := connector.MarginUsageRecord{CreatedAt: start.Add(time.Minute), Quota: 50}
	result := &connector.MarginUsageResult{QuotaPerUnit: 100, Records: []connector.MarginUsageRecord{
		{RemoteID: 19, CreatedAt: start.Add(-time.Second), Quota: 10},
		first, anonymous, first, anonymous,
		{RemoteID: 21, CreatedAt: end, Quota: 30},
	}}
	got := probeUsageRecords(key, result, start, end)
	require.Len(t, got, 2)
	require.NotEqual(t, got[0].UsageKey, got[1].UsageKey)
	require.Equal(t, start, got[0].UsedAt)
	require.Equal(t, 1.5, got[0].ActualCost+got[1].ActualCost)
}
