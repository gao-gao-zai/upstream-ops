package margin

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math"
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
		NativeBinding: &binding, NativeBillingBasis: "token", NativeGroupRatio: &ratio, NativeCoverageComplete: true,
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
			// Each hour receives only its own counter delta. The snapshots
			// already include the recharge multiplier.
			require.Equal(t, 0.5, rows[0].Cost)
			require.Equal(t, 0.75, rows[1].Cost)
			require.Equal(t, storage.MarginQualityEstimated, summary.Quality)
			require.Equal(t, 1.0, summary.CoverageRate)
			checkSnapshotProfit(t, summary, 1.25, 2.75, 0.6875)
		})
	}
}

func TestSettlementSnapshotSparseCounter(t *testing.T) {
	for _, mode := range []string{"standalone", "native"} {
		t.Run(mode, func(t *testing.T) {
			f := newSettlementSnapshot(t, mode == "native")
			f.sample(t, -30*time.Minute, 10)
			f.sample(t, 30*time.Minute, 12)
			f.sample(t, 150*time.Minute, 14)
			for _, k := range []usageKey{{2, 21}, {3, 20}} {
				require.NoError(t, f.svc.repo.AppendKeyUsage(&storage.MarginKeyUsageSnapshot{
					UpstreamChannelID: k.account, UpstreamKeyID: k.key, SampledAt: f.start, CumulativeUsage: 42,
				}))
			}
			reads := 0
			require.NoError(t, f.db.Callback().Query().Before("gorm:query").Register("count_counter_reads", func(tx *gorm.DB) {
				if !tx.DryRun && tx.Statement.Schema != nil && tx.Statement.Schema.Table == "margin_key_usage_snapshots" {
					reads++
				}
			}))
			summary, rows := f.settle(t, 2*time.Hour, false)
			require.Equal(t, 1, reads)
			// Only half of the first interval and three quarters of the
			// second lie inside [10:00, 12:00).
			require.Equal(t, 1.5, rows[0].Cost)
			require.Equal(t, 1.0, rows[1].Cost)
			checkSnapshotProfit(t, summary, 2.5, 1.5, 0.375)

			// Re-read the two independent windows. The shared interval
			// straddles 11:00 and must not be charged in full to either.
			for _, row := range rows {
				samples, err := f.svc.repo.KeyUsageWindow(2, 20, row.BucketStart, row.BucketEnd)
				require.NoError(t, err)
				usage := cumulativeUsage(samples, row.BucketStart, row.BucketEnd)
				require.Equal(t, row.Cost, usage.byBucket[row.BucketStart.In(shanghai)].cost)
			}
		})
	}
}

func TestSettlementSnapshotUnattributedHour(t *testing.T) {
	for _, mode := range []string{"standalone", "native"} {
		t.Run(mode, func(t *testing.T) {
			f := newSettlementSnapshot(t, mode == "native")
			f.sample(t, 0, 10)
			f.sample(t, 2*time.Hour, 14)
			f.down.logs[0].CreatedAt = f.start.Add(time.Hour)
			// Only the second hour has income. Replacing just that hour
			// must give the same cost as settling both hours together.
			for _, duration := range []time.Duration{2 * time.Hour, time.Hour} {
				f.up.calls = nil
				summary, rows := f.settle(t, duration, false)
				require.Equal(t, 1.0, summary.CoverageRate)
				checkSnapshotProfit(t, summary, 2, 2, 0.5)
				for i, row := range rows {
					require.Equal(t, storage.MarginQualityEstimated, row.Quality)
					require.Equal(t, []float64{0.5, 1.5}[i], row.Cost)
					require.True(t, row.BucketStart.Equal(f.down.logs[0].CreatedAt))
				}
				f.start = f.down.logs[0].CreatedAt
			}
		})
	}
}

func TestSettlementSnapshotPartialCounter(t *testing.T) {
	for _, mode := range []string{"standalone", "native"} {
		t.Run(mode+"/missing_end", func(t *testing.T) {
			f := newSettlementSnapshot(t, mode == "native")
			f.sample(t, 0, 10)
			f.sample(t, time.Hour, 10)
			f.sample(t, 90*time.Minute, 12)
			summary, rows := f.settle(t, 2*time.Hour, false)
			require.Equal(t, storage.MarginQualityEstimated, rows[0].Quality)
			require.Zero(t, rows[0].Cost)
			require.Equal(t, storage.MarginQualityIncomplete, rows[1].Quality)
			require.Equal(t, 0.25, summary.CoverageRate)
			checkSnapshotProfit(t, summary, 0, 1, 1)
		})
		t.Run(mode+"/missing_start", func(t *testing.T) {
			f := newSettlementSnapshot(t, mode == "native")
			f.sample(t, 30*time.Minute, 10)
			f.sample(t, 2*time.Hour, 13)
			summary, rows := f.settle(t, 2*time.Hour, false)
			require.Equal(t, storage.MarginQualityIncomplete, rows[0].Quality)
			require.Equal(t, storage.MarginQualityEstimated, rows[1].Quality)
			require.Equal(t, 0.75, summary.CoverageRate)
			checkSnapshotProfit(t, summary, 2, 1, 1.0/3)
		})
		t.Run(mode+"/reset_then_recovery", func(t *testing.T) {
			f := newSettlementSnapshot(t, mode == "native")
			f.sample(t, 0, 10)
			f.sample(t, 15*time.Minute, 12)
			f.sample(t, 30*time.Minute, 1)
			f.sample(t, time.Hour, 13)
			f.sample(t, 2*time.Hour, 13.5)
			summary, rows := f.settle(t, 2*time.Hour, true)
			require.Equal(t, 0.25, rows[0].Cost)
			require.Equal(t, 0.5, rows[1].Cost)
			require.Equal(t, storage.MarginQualityBackfilledEstimate, summary.Quality)
			checkSnapshotProfit(t, summary, 0.75, 3.25, 0.8125)
		})
	}
}

func TestSettlementSnapshotCounterBoundaries(t *testing.T) {
	start := time.Date(2025, 6, 1, 10, 0, 0, 0, shanghai)
	samples := []storage.MarginKeyUsageSnapshot{
		{SampledAt: start.UTC(), CumulativeUsage: 10},
		{SampledAt: start.Add(30 * time.Minute), CumulativeUsage: 11},
		{SampledAt: start.Add(time.Hour), CumulativeUsage: 12},
		{SampledAt: start.Add(2 * time.Hour), CumulativeUsage: 13},
	}
	usage := cumulativeUsage(samples, start.Add(15*time.Minute).UTC(), start.Add(90*time.Minute))
	require.Equal(t, 1.5, usage.byBucket[start].cost)
	require.Equal(t, 0.5, usage.byBucket[start.Add(time.Hour)].cost)

	// Neither an invalid sample nor a reset may be hidden by an increase
	// between the outer boundaries. The next complete hour remains usable.
	for _, value := range []float64{-1, 5, math.Inf(1), math.Inf(-1), math.NaN()} {
		samples[1].CumulativeUsage = value
		usage := cumulativeUsage(samples, start, start.Add(2*time.Hour))
		require.NotContains(t, usage.byBucket, start)
		require.Equal(t, storage.MarginQualityIncomplete, usage.forBucket(start, false).quality)
		require.Equal(t, storage.MarginQualityBackfilledEstimate, usage.forBucket(start, true).quality)
		require.Equal(t, 1.0, usage.byBucket[start.Add(time.Hour)].cost)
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

func TestNativeBillingEvidencePreservesRevenueAndBills(t *testing.T) {
	for _, basis := range []string{"media_or_mixed", "request", "unknown", "", "future"} {
		t.Run("no_estimate_"+basis, func(t *testing.T) {
			f := newSettlementSnapshot(t, true)
			f.down.logs[0].NativeBillingBasis = basis
			summary, rows := f.settle(t, 2*time.Hour, true)
			require.Equal(t, storage.NativeNonRatioCalculation, rows[0].CalculationVersion)
			require.Equal(t, storage.MarginQualityIncomplete, rows[0].Quality)
			require.Zero(t, rows[0].ExpectedRevenue)
			require.Zero(t, rows[0].ExpectedCost)
			require.Equal(t, 3.0, summary.ExpectedRevenue)
			require.Nil(t, summary.VariancePP)
		})
	}
	for _, sameModel := range []bool{true, false} {
		f := newSettlementSnapshot(t, true)
		f.down.logs[0].NativeBillingBasis = "request"
		f.down.logs[1].CreatedAt = f.start
		if sameModel {
			f.down.logs[1].ModelName = f.down.logs[0].ModelName
		}
		f.up.result = &connector.MarginUsageResult{QuotaPerUnit: 100, Records: []connector.MarginUsageRecord{{CreatedAt: f.start, Quota: 60}}}
		end := f.start.Add(time.Hour)
		require.NoError(t, f.svc.Settle(t.Context(), f.start, end, false))
		rows, err := f.svc.Detail("channel", "10", f.start, end)
		require.NoError(t, err)
		agg := storage.AggregateMargins(rows)
		require.Equal(t, 4.0, agg.Revenue)
		require.Equal(t, 3.0, agg.ExpectedRevenue)
		require.Equal(t, .75, agg.ExpectedCost)
		require.NotNil(t, agg.Cost)
		require.InDelta(t, .2, *agg.Cost, 1e-10)
		require.Nil(t, agg.VariancePP)
		require.Zero(t, agg.Samples)
		for _, row := range rows {
			require.Equal(t, storage.NativeNonRatioCalculation, row.CalculationVersion)
		}
	}
}

func TestNativeAuditPreservesLegacyPriceAndMatchesHour(t *testing.T) {
	for _, tc := range []string{"ok", "wrong_count", "mixed_terms", "missing_evidence", "short_window", "no_receipt", "backfill", "mixed_units", "partial_start"} {
		t.Run(tc, func(t *testing.T) {
			f := newSettlementSnapshot(t, true)
			for i := range f.down.logs {
				log := &f.down.logs[i]
				log.NativeAuditBasis = "terms"
				log.CreatedAt = f.start.Add(time.Minute)
				// Each raw 0.00012 / 3 rounds to zero, together to .0001.
				log.Quota = .016
			}
			u := &connector.MarginUsageResult{AuditReady: true, QuotaPerUnit: 1, Records: []connector.MarginUsageRecord{{CreatedAt: f.start, Quota: .00012}, {CreatedAt: f.start, Quota: .00012}}}
			start, end := f.start, f.start.Add(time.Hour+storage.MarginAuditLag)
			switch tc {
			case "mixed_terms":
				f.down.logs[0].NativeAuditBasis = "different"
			case "missing_evidence":
				f.down.logs[0].NativeAuditBasis = ""
			case "wrong_count":
				u.Records = append(u.Records, u.Records[0])
			case "short_window":
				end = end.Add(-time.Second)
			case "partial_start":
				start = start.Add(time.Second)
			case "no_receipt":
				u.AuditReady = false
			case "mixed_units":
				f.down.logs[1].NativeBillingBasis = "request"
			}
			req, err := nativeRevenue(1, f.down.pricing, f.down.logs, start, end)
			require.NoError(t, err)
			usage := map[usageKey]bindingUsage{{2, 20}: nativeRecords(u, start, end)}
			rows, err := req.allocateCosts(usage, nativeRecharges(f.down.logs), tc == "backfill")
			require.NoError(t, err)
			require.Len(t, rows, 2)
			for _, row := range rows {
				require.Zero(t, row.ExpectedCost)
				if tc == "ok" || tc == "wrong_count" {
					require.Equal(t, &storage.MarginAuditQuote{Basis: "terms", Dimensions: 2, Requests: 2, Charges: len(u.Records), Expected: .0001}, row.AuditQuote)
					require.Equal(t, storage.NativeRatioCalculation, row.CalculationVersion)
					require.True(t, row.CanCalibrateRate())
				} else {
					require.Nil(t, row.AuditQuote)
				}
			}
		})
	}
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
			require.Equal(t, storage.MarginQualityIncomplete, rows[1].Quality)
			require.Equal(t, 0.25, summary.CoverageRate)
			checkSnapshotProfit(t, summary, 0, 1, 1)
		})
	}
}
