package margin

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// Use the service boundary so the same snapshots exercise both calculation versions.
type settlementSnapshot struct {
	db    *gorm.DB
	svc   *Service
	down  *fakeDownstream
	up    *fakeUpstream
	start time.Time
}

func newSettlementSnapshot(t *testing.T, native bool) settlementSnapshot {
	t.Helper()
	db, err := storage.Open(storage.DBConfig{Driver: storage.DBDriverSQLite, Path: filepath.Join(t.TempDir(), "snapshot.db")})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, storage.AutoMigrate(db))

	start := time.Date(2025, 6, 1, 10, 0, 0, 0, shanghai)
	down := &storage.Downstream{ID: 1, Enabled: true}
	require.NoError(t, db.Create(down).Error)
	recharge, ratio := 3.0, 2.0
	require.NoError(t, db.Create(&storage.Channel{
		ID: 2, Name: "account", Type: storage.ChannelTypeNewAPI,
		RechargeMultiplier: &recharge, RechargeMultiplierMode: "divide",
	}).Error)
	binding := storage.DownstreamKeyBinding{
		DownstreamID: 1, DownstreamChannelID: 10, DownstreamChannelName: "channel",
		UpstreamChannelID: 2, UpstreamKeyID: 20, UpstreamRatio: 1.5,
	}
	require.NoError(t, db.Create(&binding).Error)
	first := downstream.MarginLog{
		CreatedAt: start, ChannelID: 10, GroupName: " g ", ModelName: "a", Quota: 100,
		NativeBinding: &binding, NativeGroupRatio: &ratio, NativeCoverageComplete: true,
		NativeRechargeMultiplier: &recharge, NativeRechargeMode: "divide",
	}
	second := first
	second.ModelName, second.Quota, second.CreatedAt = "b", 300, start.Add(time.Hour)
	fakeDown := &fakeDownstream{
		native: native, item: down, logs: []downstream.MarginLog{first, second},
		pricing: &downstream.MarginPricing{QuotaPerUnit: 100, GroupRatios: map[string]float64{"g": ratio}},
	}
	current := 99.0
	fakeUp := &fakeUpstream{result: &connector.MarginUsageResult{CumulativeUsage: &current}}
	svc := NewService(storage.NewMargins(db), storage.NewDownstreams(db), fakeDown,
		storage.NewChannels(db), storage.NewRates(db), fakeUp, slog.New(slog.NewTextHandler(io.Discard, nil)))
	return settlementSnapshot{db: db, svc: svc, down: fakeDown, up: fakeUp, start: start}
}

func (f settlementSnapshot) sample(t *testing.T, offset time.Duration, cumulative float64) {
	t.Helper()
	require.NoError(t, f.svc.repo.AppendKeyUsage(&storage.MarginKeyUsageSnapshot{
		UpstreamChannelID: 2, UpstreamKeyID: 20, SampledAt: f.start.Add(offset), CumulativeUsage: cumulative,
	}))
}

func (f settlementSnapshot) settle(t *testing.T, duration time.Duration, backfill bool) (*Summary, []storage.MarginFact) {
	t.Helper()
	ctx := context.Background()
	end := f.start.Add(duration)
	require.NoError(t, f.svc.Settle(ctx, f.start, end, backfill))
	require.Equal(t, []int64{20}, f.up.calls)
	rows, err := f.svc.Detail("channel", "10", f.start, end)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	summary, err := f.svc.Summary(ctx, f.start, end)
	require.NoError(t, err)
	require.Equal(t, 4.0, summary.Revenue)
	require.Equal(t, "settled", summary.SettlementStatus)
	return summary, rows
}

func checkSnapshotProfit(t *testing.T, summary *Summary, cost, profit, margin float64) {
	t.Helper()
	require.NotNil(t, summary.Cost)
	require.NotNil(t, summary.GrossProfit)
	require.NotNil(t, summary.GrossMarginRate)
	require.InDelta(t, cost, *summary.Cost, 1e-12)
	require.InDelta(t, profit, *summary.GrossProfit, 1e-12)
	require.InDelta(t, margin, *summary.GrossMarginRate, 1e-12)
}

func TestSettlementSnapshotRecordRoundingAndAllocation(t *testing.T) {
	// Two charges of 1/3 are rounded separately in v1 and once together in v2.
	for _, tc := range []struct {
		name                                string
		native                              bool
		version                             int
		first, second, cost, profit, margin float64
	}{
		{"standalone", false, 1, 0.16665, 0.49995, 0.6666, 3.3334, 0.83335},
		{"native", true, 2, 0.166675, 0.500025, 0.6667, 3.3333, 0.833325},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newSettlementSnapshot(t, tc.native)
			f.down.logs[1].CreatedAt = f.start.Add(time.Minute)
			f.down.logs[0].Quota, f.down.logs[0].PromptTokens = 50, 7
			third := f.down.logs[0]
			third.GroupName, third.ModelName = "g", " a "
			third.CompletionTokens, third.CacheTokens = 9, 3
			f.down.logs = append(f.down.logs, third)
			f.up.result = &connector.MarginUsageResult{QuotaPerUnit: 100, Records: []connector.MarginUsageRecord{
				{CreatedAt: f.start, Quota: 100}, {CreatedAt: f.start.Add(time.Minute), Quota: 100},
			}}

			summary, rows := f.settle(t, time.Hour, false)
			for i, row := range rows {
				require.Equal(t, tc.version, row.CalculationVersion)
				require.Equal(t, storage.MarginQualityExact, row.Quality)
				require.Equal(t, "g", row.DownstreamGroup)
				require.Equal(t, []string{"a", "b"}[i], row.ModelName)
				require.Equal(t, []float64{1, 3}[i], row.Revenue)
				require.Equal(t, []float64{50, 150}[i], row.UpstreamQuota)
				require.InDelta(t, []float64{tc.first, tc.second}[i], row.Cost, 1e-12)
			}
			require.Equal(t, int64(14), rows[0].PromptTokens)
			require.Equal(t, int64(9), rows[0].CompletionTokens)
			require.Equal(t, int64(3), rows[0].CacheTokens)
			require.Equal(t, 4.0, summary.ExpectedRevenue)
			require.Equal(t, 1.0, summary.ExpectedCost)
			require.Equal(t, 1.0, summary.CoverageRate)
			checkSnapshotProfit(t, summary, tc.cost, tc.profit, tc.margin)
		})
	}
}

func TestSettlementSnapshotCumulativeEvidence(t *testing.T) {
	for _, mode := range []string{"standalone", "native"} {
		t.Run(mode, func(t *testing.T) {
			f := newSettlementSnapshot(t, mode == "native")
			f.sample(t, -time.Hour, 1)
			f.sample(t, 0, 10)
			f.sample(t, time.Hour, 10.5)
			f.sample(t, 2*time.Hour, 11.25)
			f.sample(t, 3*time.Hour, 20)
			summary, rows := f.settle(t, 2*time.Hour, false)
			// The first hour uses its expected cost. The last gets the entire
			// 11.25 - 10 delta, with no second application of the multiplier.
			require.Equal(t, 0.25, rows[0].Cost)
			require.Equal(t, 1.25, rows[1].Cost)
			require.Equal(t, storage.MarginQualityEstimated, summary.Quality)
			require.Equal(t, 1.0, summary.CoverageRate)
			checkSnapshotProfit(t, summary, 1.5, 2.5, 0.625)
		})
	}
}

func TestSettlementSnapshotMissingOrResetCounter(t *testing.T) {
	for _, mode := range []string{"standalone", "native"} {
		t.Run(mode+"/missing", func(t *testing.T) {
			f := newSettlementSnapshot(t, mode == "native")
			f.sample(t, 0, 10)
			summary, _ := f.settle(t, 2*time.Hour, false)
			require.Equal(t, 1.0, summary.ExpectedCost)
			require.Equal(t, storage.MarginQualityIncomplete, summary.Quality)
			require.Zero(t, summary.CoverageRate)
			require.Nil(t, summary.Cost)
			require.Nil(t, summary.GrossProfit)
			require.Nil(t, summary.GrossMarginRate)
		})
		t.Run(mode+"/reset_on_backfill", func(t *testing.T) {
			f := newSettlementSnapshot(t, mode == "native")
			f.sample(t, 0, 10)
			f.sample(t, 2*time.Hour, 2)
			summary, rows := f.settle(t, 2*time.Hour, true)
			require.Equal(t, 0.25, rows[0].Cost)
			require.Equal(t, 0.75, rows[1].Cost)
			require.Equal(t, storage.MarginQualityBackfilledEstimate, summary.Quality)
			checkSnapshotProfit(t, summary, 1, 3, 0.75)
		})
	}
	t.Run("native/partial_price_evidence", func(t *testing.T) {
		f := newSettlementSnapshot(t, true)
		f.down.logs[0].NativeGroupRatio = nil
		summary, rows := f.settle(t, 2*time.Hour, true)
		require.Equal(t, storage.MarginQualityIncomplete, rows[0].Quality)
		require.Equal(t, storage.MarginQualityBackfilledEstimate, rows[1].Quality)
		require.Equal(t, 3.0, summary.ExpectedRevenue)
		require.Equal(t, 0.75, summary.CoverageRate)
		checkSnapshotProfit(t, summary, 0.75, 2.25, 0.75)
	})
}

func TestSettlementSnapshotReadFailure(t *testing.T) {
	for _, mode := range []string{"standalone", "native"} {
		t.Run(mode, func(t *testing.T) {
			f := newSettlementSnapshot(t, mode == "native")
			end := f.start.Add(2 * time.Hour)
			old := storage.MarginFact{
				DownstreamID: 1, DownstreamChannelID: 10, BucketStart: f.start, BucketEnd: f.start.Add(time.Hour),
				CalculationVersion: 2, SettlementStatus: "pending", Quality: storage.MarginQualityIncomplete, Revenue: 7,
			}
			require.NoError(t, f.svc.repo.UpsertFacts([]storage.MarginFact{old}))
			failure := errors.New("synthetic snapshot read failure")
			require.NoError(t, f.db.Callback().Query().Before("gorm:query").Register("fail_snapshot_read", func(tx *gorm.DB) {
				if tx.Statement.Schema != nil && tx.Statement.Schema.Table == "margin_key_usage_snapshots" {
					tx.AddError(failure)
				}
			}))
			if mode == "native" {
				require.ErrorIs(t, f.svc.Settle(context.Background(), f.start, end, true), failure)
				rows, err := f.svc.repo.ListFacts(1, f.start, end)
				require.NoError(t, err)
				require.Len(t, rows, 1)
				require.Equal(t, 7.0, rows[0].Revenue)
				return
			}
			summary, _ := f.settle(t, 2*time.Hour, true)
			require.Equal(t, storage.MarginQualityBackfilledEstimate, summary.Quality)
			checkSnapshotProfit(t, summary, 1, 3, 0.75)
		})
	}
}

func TestSettlementSnapshotObservedZeroAndEmptyHour(t *testing.T) {
	for _, mode := range []string{"standalone", "native"} {
		t.Run(mode, func(t *testing.T) {
			f := newSettlementSnapshot(t, mode == "native")
			f.up.result = &connector.MarginUsageResult{QuotaPerUnit: 100, Records: []connector.MarginUsageRecord{
				{CreatedAt: f.start, Quota: 0},
			}}
			summary, rows := f.settle(t, 2*time.Hour, false)
			require.Equal(t, storage.MarginQualityExact, rows[0].Quality)
			require.Zero(t, rows[0].Cost)
			if mode == "native" {
				require.Equal(t, storage.MarginQualityIncomplete, rows[1].Quality)
				require.Equal(t, 0.25, summary.CoverageRate)
				checkSnapshotProfit(t, summary, 0, 1, 1)
				return
			}
			// Standalone historically propagates the provider result's quality
			// even to an hour with no records. Keep that distinction visible.
			require.Equal(t, storage.MarginQualityExact, rows[1].Quality)
			require.Equal(t, 1.0, summary.CoverageRate)
			checkSnapshotProfit(t, summary, 0, 4, 1)
		})
	}
}
