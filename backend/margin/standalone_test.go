package margin

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestSettlementSnapshotStandaloneWindowReplacement(t *testing.T) {
	f := newSettlementSnapshot(t, false)
	ctx := context.Background()
	end := f.start.Add(2 * time.Hour)
	f.up.result = &connector.MarginUsageResult{QuotaPerUnit: 100, Records: []connector.MarginUsageRecord{
		{CreatedAt: f.start, Quota: 60}, {CreatedAt: f.start.Add(time.Hour), Quota: 90},
	}}
	require.NoError(t, f.svc.Settle(ctx, f.start, end, false))
	// A fact at the exclusive upper bound must survive even an empty replacement.
	require.NoError(t, f.svc.repo.UpsertFacts([]storage.MarginFact{{
		DownstreamID: 1, DownstreamChannelID: 10, BucketStart: end, BucketEnd: end.Add(time.Hour),
		ModelName: "outside", Revenue: 7, Quality: storage.MarginQualityExact, SettlementStatus: "settled",
	}}))
	read := func() []storage.MarginFact {
		t.Helper()
		rows, err := f.svc.repo.ListFacts(1, f.start, end.Add(time.Hour))
		require.NoError(t, err)
		return rows
	}
	before := read()
	require.Len(t, before, 3)
	require.Equal(t, 1, before[0].CalculationVersion)
	require.Equal(t, "settled", before[0].SettlementStatus)

	f.down.logs = f.down.logs[:1]
	f.down.logs[0].ModelName = "replacement"
	failure := errors.New("synthetic margin write failure")
	require.NoError(t, f.db.Callback().Create().After("gorm:create").Register("fail_margin_write", func(tx *gorm.DB) {
		if tx.Statement.Schema != nil && tx.Statement.Schema.Table == "margin_facts" {
			tx.AddError(failure)
		}
	}))
	require.ErrorIs(t, f.svc.Settle(ctx, f.start, end, false), failure)
	require.Equal(t, before, read())

	require.NoError(t, f.db.Callback().Create().Remove("fail_margin_write"))
	require.NoError(t, f.svc.Settle(ctx, f.start, end, false))
	after := read()
	require.Len(t, after, 2)
	require.Equal(t, "replacement", after[0].ModelName)
	require.Equal(t, before[2], after[1])

	f.down.logs = nil
	require.NoError(t, f.svc.Settle(ctx, f.start, end, false))
	require.Equal(t, before[2:], read())
}

func TestSettlementSnapshotStandaloneMissingUsage(t *testing.T) {
	t.Run("no records", func(t *testing.T) {
		f := newSettlementSnapshot(t, false)
		f.up.result = &connector.MarginUsageResult{QuotaPerUnit: 100}
		summary, rows := f.settle(t, 2*time.Hour, false)
		for _, row := range rows {
			require.Equal(t, storage.MarginQualityIncomplete, row.Quality)
		}
		require.Zero(t, summary.CoverageRate)
		require.Nil(t, summary.Cost)
		require.Nil(t, summary.GrossProfit)
	})
	t.Run("partial records during backfill", func(t *testing.T) {
		f := newSettlementSnapshot(t, false)
		f.up.result = &connector.MarginUsageResult{QuotaPerUnit: 100, Records: []connector.MarginUsageRecord{
			{CreatedAt: f.start.Add(time.Hour), Quota: 90},
		}}
		summary, rows := f.settle(t, 2*time.Hour, true)
		require.Equal(t, storage.MarginQualityIncomplete, rows[0].Quality)
		require.Equal(t, storage.MarginQualityBackfilledEstimate, rows[1].Quality)
		require.Equal(t, 0.75, summary.CoverageRate)
		checkSnapshotProfit(t, summary, 0.3, 2.7, 0.9)
	})
	t.Run("missing counter and price during backfill", func(t *testing.T) {
		f := newSettlementSnapshot(t, false)
		require.NoError(t, f.db.Model(&storage.DownstreamKeyBinding{}).
			Where("downstream_id = ?", 1).Update("upstream_ratio", 0).Error)
		summary, rows := f.settle(t, 2*time.Hour, true)
		for _, row := range rows {
			require.Equal(t, storage.MarginQualityIncomplete, row.Quality)
		}
		require.Zero(t, summary.CoverageRate)
		require.Nil(t, summary.Cost)
	})
	t.Run("missing downstream price during backfill", func(t *testing.T) {
		f := newSettlementSnapshot(t, false)
		f.down.pricing.GroupRatios = nil
		summary, rows := f.settle(t, 2*time.Hour, true)
		for _, row := range rows {
			require.Equal(t, storage.MarginQualityIncomplete, row.Quality)
			require.Zero(t, row.ExpectedRevenue)
			require.Zero(t, row.ExpectedCost)
		}
		require.Nil(t, summary.Cost)
	})
	t.Run("observations without downstream price", func(t *testing.T) {
		f := newSettlementSnapshot(t, false)
		f.down.pricing.GroupRatios = nil
		f.up.result = &connector.MarginUsageResult{QuotaPerUnit: 100, Records: []connector.MarginUsageRecord{
			{CreatedAt: f.start, Quota: 60}, {CreatedAt: f.start.Add(time.Hour), Quota: 90},
		}}
		summary, _ := f.settle(t, 2*time.Hour, false)
		require.Zero(t, summary.ExpectedCost)
		require.Equal(t, storage.MarginQualityExact, summary.Quality)
		checkSnapshotProfit(t, summary, 0.5, 3.5, 0.875)
	})
	t.Run("positive charge without revenue", func(t *testing.T) {
		f := newSettlementSnapshot(t, false)
		f.down.logs[0].Quota = 0
		f.up.result = &connector.MarginUsageResult{QuotaPerUnit: 100, Records: []connector.MarginUsageRecord{
			{CreatedAt: f.start, Quota: 60}, {CreatedAt: f.start.Add(time.Hour), Quota: 0},
		}}
		end := f.start.Add(2 * time.Hour)
		require.NoError(t, f.svc.Settle(context.Background(), f.start, end, false))
		rows, err := f.svc.repo.ListFacts(1, f.start, end)
		require.NoError(t, err)
		require.Len(t, rows, 2)
		require.Equal(t, storage.MarginQualityIncomplete, rows[0].Quality)
		require.Equal(t, storage.MarginQualityExact, rows[1].Quality)
	})
	t.Run("shared key", func(t *testing.T) {
		f := newSettlementSnapshot(t, false)
		require.NoError(t, f.db.Create(&storage.DownstreamKeyBinding{
			DownstreamID: 1, DownstreamChannelID: 11, UpstreamChannelID: 2, UpstreamKeyID: 20,
		}).Error)
		f.up.result = &connector.MarginUsageResult{QuotaPerUnit: 100, Records: []connector.MarginUsageRecord{
			{CreatedAt: f.start, Quota: 30},
		}}
		end := f.start.Add(2 * time.Hour)
		require.NoError(t, f.svc.Settle(context.Background(), f.start, end, true))
		rows, err := f.svc.repo.ListFacts(1, f.start, end)
		require.NoError(t, err)
		require.Len(t, rows, 2)
		for _, row := range rows {
			require.Equal(t, storage.MarginQualityUnavailable, row.Quality)
		}
	})
}
