package strategy

import (
	"math"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/simulator"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

func TestNativeEstimateCannotConfirmItsOwnContract(t *testing.T) {
	fact := storage.MarginFact{CalculationVersion: storage.NativeRatioCalculation,
		Revenue: 1, ExpectedRevenue: 1, Cost: .2, ExpectedCost: .2}
	for _, quality := range []storage.MarginQuality{storage.MarginQualityEstimated, storage.MarginQualityBackfilledEstimate, storage.MarginQualityExact} {
		fact.Quality = quality
		rows := []storage.MarginFact{fact}
		require.Equal(t, quality == storage.MarginQualityExact, gradeContractBasis(rows) == "high")
		require.Equal(t, quality == storage.MarginQualityExact, storage.AggregateMargins(rows).Samples == 1)
	}
	fact.ExpectedRevenue = .5
	require.Equal(t, "medium", gradeContractBasis([]storage.MarginFact{fact}))
}

func TestPricingDecisionContractPrimaries(t *testing.T) {
	now := time.Date(2026, 1, 2, 0, 30, 0, 0, time.UTC)
	svc := &Service{}
	channels := []downstream.RemoteChannel{
		{ID: 1, Status: 1, Groups: []string{"Plus"}, Priority: -1, Weight: 0,
			Binding: &storage.DownstreamKeyBinding{UpstreamKeyGroup: "a", UpstreamRatio: 0.25}},
		{ID: 2, Status: 1, Groups: []string{"Plus"}, Priority: -1, Weight: 20,
			Binding: &storage.DownstreamKeyBinding{UpstreamKeyGroup: "b", UpstreamRatio: 0.75}},
		{ID: 3, Status: 1, Groups: []string{"Plus"}, Priority: -2},
		{ID: 4, Status: 2, Groups: []string{"Plus"}, Priority: 1},
	}
	margin, confidence := svc.contractGroupMargin("Plus", 1, channels, nil, now)
	require.NotNil(t, margin)
	require.Equal(t, 0.375, *margin) // Weights include the fixed +10.
	require.Equal(t, "medium", confidence)

	channels[2].Priority = -1
	margin, confidence = svc.contractGroupMargin("Plus", 1, channels, nil, now)
	require.Nil(t, margin)
	require.Equal(t, "low", confidence)
}

func TestPricingDecisionFloorGrid(t *testing.T) {
	require.Equal(t, 0.0, ceilToPrecision(-1, 2))
	require.Equal(t, 0.3, ceilToPrecision(math.Nextafter(0.3, 1), 2))
	require.Equal(t, 0.31, ceilToPrecision(0.30001, 2))
	require.Equal(t, 0.3001, ceilToPrecision(0.30001, 7))

	routes := []simulator.Route{{ChannelID: 1, Share: 1, CostBase: 0.2}}
	for _, tc := range []struct {
		name            string
		modelCost, want float64
	}{
		{"first rounded point", 0.25, 0.31},
		{"step 64 passes the model shock", 0.90, 0.95},
		{"step 65 excluded so return the floor", 0.91, 0.31},
	} {
		t.Run(tc.name, func(t *testing.T) {
			models := map[string][]simulator.Route{"expensive": {{ChannelID: 1, Share: 1, CostBase: tc.modelCost}}}
			ratio, results := costFloorRaise(routes, models, 0.30001, 2, 0, 1)
			require.Equal(t, tc.want, ratio)
			require.Equal(t, simulator.Evaluate(routes, tc.want, 0, 1), results)
		})
	}
}

func TestPricingDecisionCandidateOrder(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		raw, threshold, want float64
		targets, visits      []float64
	}{
		{"closest margin beats closest price", 0.914, 0, 0.92, []float64{0.216}, []float64{0.91, 0.92}},
		{"equal margins prefer raw distance", 0.914, 0, 0.91, []float64{0.215}, []float64{0.91, 0.92}},
		{"all above target minimize move", 0.914, 0, 0.92, []float64{0.20}, []float64{0.91, 0.92}},
		{"all below target still score margins", 1.024, 0, 1.03, []float64{0.40}, []float64{1.02, 1.03}},
		{"finite target includes current first", 0.996, 0, 0.99, []float64{0.291}, []float64{1, 0.99}},
		{"invalid target stops on substep", 0.996, 0, 1, []float64{math.NaN()}, []float64{1}},
		{"lower search stops below current", 0.914, 0.95, 0.95, nil, []float64{0.91, 0.92, 0.95, 0.93, 0.94}},
		{"raise search returns first passing tick", 1.021, 1.06, 1.06, nil, []float64{1.02, 1.03, 1.05, 1.07, 1.06}},
		{"failed lower falls back to current", 0.914, 1, 1, nil, []float64{0.91, 0.92, 0.95, 0.97, 0.98, 0.99, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var visits []float64
			evaluate := func(ratio float64) ([]simulator.Result, bool) {
				visits = append(visits, ratio)
				margin := ratio - 0.7
				return []simulator.Result{{Revenue: ratio, Margin: &margin}}, ratio >= tc.threshold
			}
			ratio, results := selectRatioCandidateWithEvaluator(tc.raw, 1, 0.90, 1.08, 2, evaluate, tc.targets...)
			require.Equal(t, tc.visits, visits)
			require.Equal(t, tc.want, ratio)
			require.Len(t, results, 1)
			require.Equal(t, tc.want, results[0].Revenue)
		})
	}
}

func TestPricingDecisionHistoryDirection(t *testing.T) {
	for _, tc := range []struct {
		before, after, direction string
		move                     float64
	}{
		{`{"ratio":1}`, `{"ratio":1.25}`, "raise", 0.25},
		{`{"ratio":2}`, `{"ratio":1}`, "lower", 0.5},
		{`{"ratio":2}`, `{"ratio":0}`, "lower", 1},
		{`{"ratio":0}`, `{"ratio":1}`, "", 0},
		{`{"ratio":1}`, `{"ratio":1.0000000000005}`, "", 0},
		{`{"ratio":1}`, `{"ratio":"2"}`, "", 0},
		{`invalid`, `{"ratio":2}`, "", 0},
	} {
		direction, move, ok := ratioHistoryDirection(storage.RatioActionHistory{BeforeJSON: tc.before, AfterJSON: tc.after})
		require.Equal(t, tc.direction != "", ok)
		require.Equal(t, tc.direction, direction)
		require.Equal(t, tc.move, move)
	}
}

func TestPricingDecisionAutomationReasons(t *testing.T) {
	day := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	now := day.Add(30 * time.Minute)
	svc := seedStreakPriceHistoryAt(t, []streakPriceChange{
		{1.5, 1, false}, {1, 0.75, false}, {0.75, 1, true}, {1, 0.875, false},
	}, []time.Time{day.Add(-time.Minute), day, day.Add(10 * time.Minute), day.Add(25 * time.Minute)})
	control := storage.EffectiveStrategyPriceControl{
		MinRevenue: 1, LowerMinCoverage: 0.8, LowerCooldownMinutes: 60, RaiseToLowerLockMinutes: 30,
		DailyMaxLowerPct: 0.4, MaxConsecutiveLowers: 1, LowerConfirmations: 3, LowerStableWindowMinutes: 6,
	}
	assess := func(emergency bool) ratioAutomationAssessment {
		return svc.assessRatioAutomation("Plus", "lower", 0.875, 0.75, storage.MarginAggregate{}, control, emergency, now)
	}
	got := assess(false)
	require.False(t, got.eligible)
	require.Equal(t, 0.375, got.dailyDirectionPct)
	require.Equal(t, 1, got.consecutiveDirectionCount)
	require.Equal(t, 2, got.confirmationCount) // Latest observation exactly at the six-minute cutoff.
	require.Equal(t, []string{
		"窗口收入 0.0000 低于最低有效收入 1.0000",
		"成本覆盖率 0.00% 低于门槛 80.00%",
		"降价冷却尚未结束",
		"涨价后的反向降价锁定尚未结束",
		"本次降价将超过 UTC 单日累计降幅上限",
		"连续降价次数已达到上限",
		"降价连续确认 2/3",
	}, got.reasons)

	emergency := assess(true)
	require.Equal(t, []string{got.reasons[0], got.reasons[1], got.reasons[6]}, emergency.reasons)
	require.Equal(t, got.consecutiveDirectionCount, emergency.consecutiveDirectionCount)
	require.Equal(t, got.dailyDirectionPct, emergency.dailyDirectionPct)
}
