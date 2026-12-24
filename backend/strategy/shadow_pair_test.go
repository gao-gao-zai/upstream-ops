package strategy

import (
	"encoding/json"
	"math"
	"math/rand"
	"slices"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/simulator"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

func pairFixture(costs ...float64) (shadowPriceInput, routeComparison) {
	in := previewInput()
	in.Current, in.Target = .20, .35
	s := routeComparison{group: "g", policy: storage.DefaultStrategyPolicy(), signals: map[int64]channelHealth{}, models: map[string]struct{}{"x": {}}}
	for i, cost := range costs {
		id := int64(i + 1)
		ch := coverageChannel(id, "x")
		ch.Binding.UpstreamChannelID = uint(id)
		ch.Binding.UpstreamRatio = cost
		ch.Weight = 5000
		if i >= 2 {
			ch.Priority--
		}
		s.channels = append(s.channels, ch)
		s.signals[id] = channelHealth{fresh: true, state: storage.HealthStateHealthy, rawState: storage.HealthStateHealthy}
		s.candidates = append(s.candidates, candidateInfo{channel: ch, confidence: "high", costBase: cost, costBasis: CostBasis{Contract: cost},
			supportedModels: map[string]struct{}{"x": {}}, modelCostBases: map[string]float64{"x": cost}, modelConfidences: map[string]string{"x": "high"}})
	}
	s.selected = s.candidates[:min(2, len(s.candidates))]
	return in, s
}

func TestJointBothGatewayDrawsAndHistoricalBoundaries(t *testing.T) {
	// Exhaust all possible integer draws, including the inclusive comparison
	// in the DB path and either DB tie order. No dependency on random samples.
	for _, w := range [][2]int{{0, 0}, {60, 20}, {0, 10}, {1, 1}, {3, 1}, {1, 8}, {6000, 4000}, {7000, 3000}} {
		a, b := w[0], w[1]
		cache := .5
		if a+b > 0 {
			cache = float64(a) / float64(a+b)
		}
		lo, hi := cache, cache
		for _, first := range []bool{true, false} {
			if first && a < b || !first && a > b {
				continue
			}
			hits := 0
			for draw := 0; draw < a+b+20; draw++ {
				if first && draw-a-10 <= 0 || !first && draw-b-10 > 0 {
					hits++
				}
			}
			r := float64(hits) / float64(a+b+20)
			lo, hi = min(lo, r), max(hi, r)
		}
		gotLo, gotHi := pairShares(a, b)
		require.Equal(t, lo, gotLo)
		require.Equal(t, hi, gotHi)
	}
	// Historical G04. A 60% cache share just reaches 34% margin. The other
	// draw falls short, so both must be checked before suggesting a hold.
	in, s := pairFixture(.12, .15)
	j := s.search(in)
	require.NotNil(t, j.Choice)
	require.Equal(t, .20, j.Choice.Ratio)
	require.Equal(t, [2]int{6001, 3999}, j.Choice.Weights)
	require.True(t, j.Choice.meets(in.Tolerance))
	j.useIncidentChoice()
	require.Equal(t, [2]int{5000, 5000}, j.Choice.Weights)
	require.False(t, j.Choice.meets(in.Tolerance))
	// G06. Even equal prices face the 5% shock.
	in, s = pairFixture(.17, .17)
	in.Current = .19
	require.Equal(t, .20, s.search(in).Choice.Ratio)
	// G02. No amount of reweighting rescues a takeover above the ceiling.
	in, s = pairFixture(.07, .20)
	in.Current = .13
	require.Nil(t, s.search(in).Choice)
}

func TestJointFindsNarrowCrossModelInterval(t *testing.T) {
	in, s := pairFixture(.89, 1)
	in.Current, in.Floor, in.MaxRaise = 1, 0, 0
	s.models["y"] = struct{}{}
	for i, c := range s.candidates {
		c.supportedModels["y"] = struct{}{}
		c.modelCostBases["y"] = []float64{1, .915}[i]
		c.modelConfidences["y"] = "high"
	}
	s.facts = []storage.MarginFact{{ModelName: "x", Revenue: 1000}, {ModelName: "y", Revenue: 1}}
	j := s.search(in)
	require.NotNil(t, j.Choice)
	require.Equal(t, 1.0, j.Choice.Ratio)
	require.Greater(t, j.Choice.Share[0], .4329)
	require.Less(t, j.Choice.Share[1], .4398)
	require.LessOrEqual(t, j.Choice.Worst, 1.0)
	delete(s.candidates[0].supportedModels, "y")
	require.Nil(t, s.search(in).Choice)
}

func TestJointAvoidsRaiseBeforeCeilingAndRespectsIncident(t *testing.T) {
	in, s := pairFixture(.12, .22, .14)
	in.NormalCost, in.StressCost, in.TakeoverCost = .17, .19, .22
	g := &shadowGroup{Input: &in}
	g.compareRoutes(in, s)
	require.Nil(t, g.Fallback) // old pair can still raise within authorization
	require.Equal(t, [2]int64{1, 3}, g.Joint.Choice.Channels)
	require.Equal(t, .20, g.Joint.Choice.Ratio)
	in, s = pairFixture(.12, .15, .13)
	in.NormalCost, in.StressCost, in.TakeoverCost = .135, .15, .15
	s.policy.MaxPrimaryShare = .55
	g = &shadowGroup{Input: &in}
	g.compareRoutes(in, s)
	require.Equal(t, [2]int64{1, 3}, g.Joint.Choice.Channels)
	summary := map[string]any{"groups": []map[string]any{{"group": "g"}}}
	base, _ := jsonString(summary)
	output := appendShadow(base, summary, map[string]*shadowGroup{"g": g}, []pendingAction{{reason: "health_failover", affectedGroups: []string{"g"}}}, 32768)
	require.Contains(t, output, `"incident":true`)
	require.Equal(t, [2]int64{1, 2}, g.Joint.Choice.Channels)
	require.Equal(t, [2]int{5000, 5000}, g.Joint.Choice.Weights)
}

func TestJointReplacesFailedPairAndNeverSuggestsSingleRoute(t *testing.T) {
	in, s := pairFixture(.09, .10, .11, .12)
	s.signals[1] = channelHealth{fresh: true, state: storage.HealthStateOpen, rawState: storage.HealthStateOpen}
	s.signals[2] = channelHealth{fresh: true, state: storage.HealthStateOpen, rawState: storage.HealthStateOpen}
	g := shadowGroup{Input: &in}
	g.compareRoutes(in, s)
	require.Nil(t, g.Input)
	require.Equal(t, "unverified_health", g.Preview.Reason)
	require.Equal(t, [2]int64{3, 4}, g.Joint.Choice.Channels)
	s.candidates[3].channel.Groups = []string{"g", "free"}
	require.Nil(t, s.search(in).Choice)
	s.candidates[3].channel.Groups = []string{"g"}
	s.groupBillingUnknown = true
	require.Nil(t, s.search(in).Choice)
	s.groupBillingUnknown = false
	s.policy.IgnoreChannelModels = true
	s.candidates[3].supportedModels = nil
	require.True(t, s.search(in).GroupOnly)
	require.NotNil(t, s.search(in).Choice)
}

func TestJointSummaryShedsWeightsAndPairTogether(t *testing.T) {
	in, s := pairFixture(.07, .20, .08)
	in.Current, in.NormalCost, in.StressCost, in.TakeoverCost = .13, .109, .15, .20
	g := &shadowGroup{Input: &in}
	g.compareRoutes(in, s)
	require.NotNil(t, g.Fallback)
	require.NotEmpty(t, g.Fallback.Channels)
	summary := map[string]any{"groups": []map[string]any{{"group": "g"}}}
	base, _ := jsonString(summary)
	groups := map[string]*shadowGroup{"g": g}
	full := appendShadow(base, summary, groups, nil, 32768)
	require.Contains(t, full, `"joint":`)
	require.Contains(t, full, `"proposed_channels":`)
	compact := appendShadow(base, summary, groups, nil, len(full)-len(base)-120)
	require.Contains(t, compact, `"no_safe_tick"`)
	require.NotContains(t, compact, `"joint":`)
	require.NotContains(t, compact, `"proposed_channels":`)
	require.Equal(t, full, appendShadow(base, summary, groups, nil, 32768))
}

func TestJointGatesAndBoundedSearch(t *testing.T) {
	in, s := pairFixture(.12, .15)
	for _, mutate := range []func(*routeComparison){
		func(s *routeComparison) { s.channels[0].Groups = []string{"g", "free"} },
		func(s *routeComparison) { s.channels[1].Binding = nil },
		func(s *routeComparison) {
			s.signals[1] = channelHealth{state: storage.HealthStateHealthy, rawState: storage.HealthStateOpen, fresh: true}
		},
		func(s *routeComparison) { s.candidates[1].channel.Binding.UpstreamChannelID = 1 },
		func(s *routeComparison) { s.candidates[1].nonRatioBilling = true },
		func(s *routeComparison) { s.groupBillingUnknown = true },
		func(s *routeComparison) { s.candidates[0].modelConfidences["x"] = "medium" },
		func(s *routeComparison) { s.candidates[0].modelCostBases["x"] = math.NaN() },
		func(s *routeComparison) { s.policy.MaxPrimaryShare = .50 }, // DB equal-weight tie has one extra draw
		func(s *routeComparison) { s.policy.MinPrimaryChannels = 3 },
	} {
		_, fresh := pairFixture(.12, .15)
		mutate(&fresh)
		require.Nil(t, fresh.search(in).Choice)
	}
	s.channels[0].Weight, s.channels[1].Weight = 60, 20
	require.NotEqual(t, [2]int{60, 20}, s.search(in).Choice.Weights)
	in, s = pairFixture(.30, .31, .44, .45, .46, .47, .48, .49, .50, .51, .10, .11)
	j := s.search(in)
	require.False(t, j.Complete)
	require.Equal(t, shadowPairBudget, j.Checked)
	require.Equal(t, [2]int64{11, 12}, j.Choice.Channels)
	slices.Reverse(s.candidates)
	slices.Reverse(s.channels)
	require.Equal(t, j.Choice, s.search(in).Choice)

	// Late IDs with a single viable incumbent must still get a shot
	// before the best 32 combinations of entirely new routes.
	costs := []float64{.11, .40}
	for i := 0; i < 40; i++ {
		costs = append(costs, .08+float64(i)/10000)
	}
	in, s = pairFixture(costs...)
	j = s.search(in)
	require.False(t, j.Complete)
	require.Equal(t, 1, j.Choice.Added)
	require.Contains(t, j.Choice.Channels, int64(1))
}

func TestJointPlannerIsDiagnosticOnly(t *testing.T) {
	repo, _, _, _, _, _ := openStrategyTestDB(t)
	svc := &Service{repo: repo}
	in, s := pairFixture(.12, .15, .21)
	p := s.policy
	p.TargetMargin, p.BandLow, p.BandHigh, p.AutoMinCostConfidence = .35, .30, .40, "medium"
	p.RatioPrecision, p.MaxRaisePct = 2, .50
	state := &downstream.ControlState{Hash: "snapshot", GroupRatios: map[string]float64{"g": in.Current}, Channels: s.channels}
	build := func() (*storage.RecommendationPlan, []storage.RecommendationAction, []storage.StrategyScenarioResult) {
		plan, actions, scenarios, err := svc.buildPlan(p, state, nil, nil, s.signals, healthSummary{used: true}, "test", time.Unix(1770000000, 0))
		require.NoError(t, err)
		return plan, actions, scenarios
	}
	plan, actions, scenarios := build()
	var out struct {
		Shadow struct {
			Groups map[int]shadowGroup `json:"groups"`
		} `json:"shadow_v2"`
	}
	require.NoError(t, json.Unmarshal([]byte(plan.SummaryJSON), &out))
	j := out.Shadow.Groups[0].Joint
	require.NotNil(t, j)
	require.NotNil(t, j.Choice)
	require.True(t, j.Choice.meets(in.Tolerance))
	require.Equal(t, in.Current, j.Choice.Ratio)
	require.NotContains(t, plan.SummaryJSON, "incidentChoice")
	for id, h := range s.signals {
		h.fresh = false
		s.signals[id] = h
	}
	stale, actions2, scenarios2 := build()
	require.NotContains(t, stale.SummaryJSON, `"choice":`)
	require.Equal(t, actions, actions2)
	require.Equal(t, scenarios, scenarios2)
	require.Equal(t, plan.PlanDigest, stale.PlanDigest)
}

// Compare the bounded solver with every positive integer allocation totaling
// 10,000. The oracle directly evaluates both share bounds and each survivor.
func TestJointPriceAndTargetAgainstExhaustiveWeights(t *testing.T) {
	rng := rand.New(rand.NewSource(740142))
	for trial := 0; trial < 100; trial++ {
		in, s := pairFixture(.1, .2)
		in.Current = .10 + rng.Float64()*.3
		in.Target = .15 + rng.Float64()*.4
		in.Precision = []int{2, 4}[trial%2]
		s.policy.MaxPrimaryShare = .5 + rng.Float64()*.5
		s.models["y"] = struct{}{}
		for _, c := range s.candidates {
			c.supportedModels["y"] = struct{}{}
			c.modelConfidences["y"] = "high"
			for _, m := range []string{"x", "y"} {
				c.modelCostBases[m] = .05 + rng.Float64()*.3
			}
		}
		var best float64
		target := false
		for x := 1; x < 10000; x++ {
			l, h := pairShares(x, 10000-x)
			if max(h, 1-l) > s.policy.MaxPrimaryShare+1e-12 {
				continue
			}
			var worst, mean float64
			for _, share := range []float64{l, h} {
				total := 0.
				for _, m := range []string{"x", "y"} {
					a, b := s.candidates[0].modelCostBases[m], s.candidates[1].modelCostBases[m]
					cost := share*a + (1-share)*b
					total += cost / 2
					worst = max(worst, a, b, cost*simulator.ShockCostMultiplier)
				}
				mean = max(mean, total)
			}
			price := in.Current
			if 1-worst/price+1e-12 < in.Floor {
				price = ceilToPrecision(worst/(1-in.Floor), in.Precision)
				if price > in.Current*(1+in.MaxRaise)+1e-12 {
					continue
				}
			}
			if best == 0 || price < best {
				best, target = price, false
			}
			if price == best && 1-mean/price+1e-12 >= in.Target-in.Tolerance {
				target = true
			}
		}
		got := s.search(in).Choice
		if best == 0 {
			require.Nil(t, got, "trial %d", trial)
			continue
		}
		require.NotNil(t, got, "trial %d", trial)
		require.Equal(t, best, got.Ratio, "trial %d", trial)
		require.Equal(t, target, got.meets(in.Tolerance), "trial %d", trial)
	}
}
