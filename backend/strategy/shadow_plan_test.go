package strategy

import (
	"encoding/json"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/simulator"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

func TestShadowPlanIsSeparateFromLegacyPriceAndDigest(t *testing.T) {
	repo, _, _, _, _, _ := openStrategyTestDB(t)
	svc := &Service{repo: repo}
	p := storage.DefaultStrategyPolicy()
	p.TargetMargin, p.BandLow, p.BandHigh = .50, .30, .70
	p.RatioPrecision, p.MaxRaisePct, p.MaxLowerPct = 2, .5, .5
	p.AutoMinCostConfidence, p.IgnoreChannelModels = "medium", true
	state := &downstream.ControlState{Hash: "snapshot", GroupRatios: map[string]float64{"g": .20}}
	signals := map[int64]channelHealth{}
	for _, id := range []int64{3, 2, 1, 4, 5} {
		ch := coverageChannel(id, "private-model")
		ch.Name, ch.Binding.UpstreamKeyName, ch.Binding.UpstreamRatio = "private-name", "private-key-name", .08
		ch.Weight = 40
		signals[id] = channelHealth{state: storage.HealthStateHealthy, rawState: storage.HealthStateHealthy, fresh: true, reason: "private-health"}
		switch id {
		case 3:
			ch.Status = 2
		case 4:
			ch.Binding, ch.Priority = nil, 1
		case 5:
			signals[id] = channelHealth{state: storage.HealthStateOpen}
			ch.Priority = 1
		}
		state.Channels = append(state.Channels, ch)
	}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	plan, actions, scenarios, err := svc.buildPlan(p, state, nil, nil, signals, healthSummary{used: true}, "test", now)
	require.NoError(t, err)
	require.Equal(t, digest(map[string]any{"input": plan.InputDigest, "actions": actions, "scenarios": scenarios}), plan.PlanDigest)
	for _, action := range actions {
		require.NotEqual(t, "set_group_ratio", action.ActionType)
		require.NotContains(t, action.ImpactJSON, "shadow_v2")
	}
	var view struct {
		Groups []struct {
			Proposed float64 `json:"proposed_ratio"`
		} `json:"groups"`
		Shadow struct {
			Routing     string              `json:"gateway_routing"`
			Feasibility string              `json:"takeover_feasibility"`
			Groups      map[int]shadowGroup `json:"groups"`
		} `json:"shadow_v2"`
	}
	require.NoError(t, json.Unmarshal([]byte(plan.SummaryJSON), &view))
	require.Len(t, view.Groups, 1)
	require.Equal(t, .20, view.Groups[0].Proposed)
	require.Equal(t, "unknown", view.Shadow.Routing)
	require.Equal(t, "unknown", view.Shadow.Feasibility)
	group := view.Shadow.Groups[0]
	require.NotNil(t, group.Input)
	require.Equal(t, .16, group.Preview.Ratio)
	require.Len(t, group.Candidates, 5)
	require.Len(t, group.QuoteRevision, 64)
	for i, stage := range []string{"selected", "selected", "disabled", "unbound", "health_excluded"} {
		require.Equal(t, int64(i+1), group.Candidates[i].ID)
		require.Equal(t, stage, group.Candidates[i].Stage)
	}
	raw, err := json.Marshal(decodeMap(plan.SummaryJSON)["shadow_v2"])
	require.NoError(t, err)
	require.NotContains(t, string(raw), "private-")
	require.NoError(t, repo.CreatePlan(plan, actions, scenarios))
	got, err := svc.Plan(plan.ID)
	require.NoError(t, err)
	require.Equal(t, decodeMap(plan.SummaryJSON)["shadow_v2"], got.Summary["shadow_v2"])

	// Legacy compatibility without a health source is not observed health.
	plan, _, _, err = svc.buildPlan(p, state, nil, nil, nil, healthSummary{}, "test", now)
	require.NoError(t, err)
	shadow := decodeMap(plan.SummaryJSON)["shadow_v2"].(map[string]any)
	blocked := shadow["groups"].(map[string]any)["0"].(map[string]any)
	require.NotContains(t, blocked, "input")
	require.Equal(t, "uncertain_health_or_cost", blocked["preview"].(map[string]any)["reason"])
	require.Equal(t, "unknown", blocked["candidates"].([]any)[0].(map[string]any)["health"])
}

func TestShadowDoesNotInferRedundancyFromDistinctModels(t *testing.T) {
	selected := []candidateInfo{
		{channel: coverageChannel(1, "x"), healthState: storage.HealthStateHealthy, confidence: "medium"},
		{channel: coverageChannel(2, "y"), healthState: storage.HealthStateHealthy, confidence: "medium"},
	}
	routes := []simulator.Route{{ChannelID: 1, Share: .5, CostBase: .12}, {ChannelID: 2, Share: .5, CostBase: .10}}
	var group shadowGroup
	group.price(previewInput(), selected, routes, map[string][]simulator.Route{"x": routes[:1], "y": routes[1:]}, .7, true, true)
	require.Nil(t, group.Input)
	require.Equal(t, "no_takeover", group.Preview.Reason)
	group.price(previewInput(), selected[:1], routes[:1], nil, .7, true, true)
	require.Nil(t, group.Input)
	require.Equal(t, "no_takeover", group.Preview.Reason)
}

func TestShadowFallbackKeepsTheOriginalRejection(t *testing.T) {
	p := storage.DefaultStrategyPolicy()
	in := previewInput()
	in.Current, in.NormalCost, in.StressCost, in.TakeoverCost = .13, .24048, .27, .30
	signals := map[int64]channelHealth{}
	makeCandidate := func(id int64, cost float64) candidateInfo {
		channel := coverageChannel(id, "x")
		channel.Binding.UpstreamChannelID = uint(id)
		signals[id] = channelHealth{state: storage.HealthStateHealthy, rawState: storage.HealthStateHealthy, fresh: true}
		return candidateInfo{channel: channel, confidence: "high", costBase: cost, costBasis: CostBasis{Contract: cost},
			supportedModels: map[string]struct{}{"x": {}}, modelConfidences: map[string]string{"x": "high"}, modelCostBases: map[string]float64{"x": cost}}
	}
	selected := []candidateInfo{makeCandidate(1, .30), makeCandidate(2, .10)}
	run := func(extra []candidateInfo, mixed bool) shadowGroup {
		t.Helper()
		g := shadowGroup{Input: &in}
		g.compareRoutes(in, routeComparison{group: "g", channels: []downstream.RemoteChannel{selected[0].channel, selected[1].channel},
			selected: selected, candidates: append(extra, selected...), models: map[string]struct{}{"x": {}},
			signals: signals, policy: p, groupBillingUnknown: mixed, originalBillingUnknown: mixed})
		return g
	}
	cheap, dear := makeCandidate(3, .11), makeCandidate(4, .14)
	g := run([]candidateInfo{dear, cheap}, false)
	require.Equal(t, "no_safe_tick", (&shadowWindow{}).quote(*g.Input).Reason)
	require.NotNil(t, g.Fallback)
	require.Equal(t, .19, g.Fallback.Maximum)
	require.Equal(t, .15, g.Fallback.Gap)
	require.True(t, g.Fallback.Complete)
	require.Equal(t, []int64{2, 3}, g.Fallback.Channels)
	require.Equal(t, .13, g.Fallback.Ratio)
	require.Equal(t, .16, run([]candidateInfo{dear}, false).Fallback.Ratio)
	require.Empty(t, run(nil, false).Fallback.Channels)
	require.Equal(t, "unverified_billing_basis", run(nil, true).Preview.Reason)
	signals[3] = channelHealth{state: storage.HealthStateHealthy, rawState: storage.HealthStateHealthy}
	require.Empty(t, run([]candidateInfo{cheap}, false).Fallback.Channels)
	signals[3] = channelHealth{state: storage.HealthStateHealthy, rawState: storage.HealthStateOpen, fresh: true}
	require.Empty(t, run([]candidateInfo{cheap}, false).Fallback.Channels)
	cheap = makeCandidate(3, .11)
	cheap.nonRatioBilling = true
	require.Empty(t, run([]candidateInfo{cheap}, false).Fallback.Channels)
	cheap.nonRatioBilling = false
	cheap.channel.Binding.UpstreamChannelID = 2
	require.Empty(t, run([]candidateInfo{cheap}, false).Fallback.Channels)
	cheap = makeCandidate(3, .11)
	cheap.supportedModels = nil
	require.Empty(t, run([]candidateInfo{cheap}, false).Fallback.Channels)
	var many []candidateInfo
	for i := int64(9); i < 25; i++ {
		many = append(many, makeCandidate(i, .24))
	}
	limited := run(many, false).Fallback
	require.False(t, limited.Complete)
	require.Equal(t, shadowPairBudget, limited.Checked)
	p.MinPrimaryChannels = 3
	require.Equal(t, "preserve_redundancy", run(nil, false).Fallback.Next)
	signals[2] = channelHealth{state: storage.HealthStateHealthy, rawState: storage.HealthStateUnknown}
	require.Equal(t, "unverified_health", run(nil, false).Preview.Reason)
}

func TestMixedBillingBlocksAutomaticFloorRepair(t *testing.T) {
	repo, margins, downstreams, _, _, _ := openStrategyTestDB(t)
	require.NoError(t, downstreams.Create(&storage.Downstream{ID: 1, Enabled: true}))
	svc := &Service{repo: repo, margins: margins, downstreams: downstreams}
	p, state := floorRepairFixture(.139)
	now := time.Now()
	signals := map[int64]channelHealth{1: {state: storage.HealthStateHealthy, rawState: storage.HealthStateHealthy}}
	row := storage.MarginFact{DownstreamGroup: "Plus", DownstreamChannelID: 1, ModelName: "a", Revenue: 1, BucketStart: now.Add(-time.Hour), BucketEnd: now, SettlementStatus: "settled", Quality: storage.MarginQualityIncomplete}
	for _, v := range []int{2, storage.NativeNonRatioCalculation} {
		row.CalculationVersion = v
		plan, actions, _, err := svc.buildPlan(p, &state, []storage.MarginFact{row}, nil, signals, healthSummary{used: true}, "test", now)
		require.NoError(t, err)
		require.Len(t, actions, 1)
		require.Equal(t, "set_group_ratio", actions[0].ActionType)
		require.Equal(t, v == 2, actions[0].AutoEligible)
		if v == 2 {
			require.NoError(t, svc.validateAutomaticRatioActions(actions, p, now))
			newFact := row
			newFact.DownstreamID, newFact.CalculationVersion = 1, storage.NativeNonRatioCalculation
			require.NoError(t, margins.UpsertFacts([]storage.MarginFact{newFact}))
			require.ErrorContains(t, svc.validateAutomaticRatioActions(actions, p, now), "计费口径")
		}
		if v == storage.NativeNonRatioCalculation {
			require.Contains(t, plan.SummaryJSON, "unverified_billing_basis")
			require.Contains(t, actions[0].ImpactJSON, "unverified_billing_basis")
			require.ErrorContains(t, svc.validateAutomaticRatioActions(actions, p, now), "计费口径")
		}
	}
}

func TestShadowSummaryIncidentAndSizeLimits(t *testing.T) {
	in := previewInput()
	summary := map[string]any{"groups": []map[string]any{{"group": "g"}}, "other": "retained"}
	base, err := jsonString(summary)
	require.NoError(t, err)
	groups := map[string]*shadowGroup{"g": {Input: &in}, "unlisted-private": {Preview: shadowQuote{Reason: "no_contract_or_sales"}}}
	routing := []pendingAction{{reason: "health_failover", affectedGroups: []string{"g"}}}
	render := func(budget int) string {
		result := appendShadow(base, summary, groups, routing, budget)
		require.LessOrEqual(t, len(result)-len(base), budget)
		require.JSONEq(t, base, func() string {
			clean := decodeMap(result)
			delete(clean, "shadow_v2")
			s, err := jsonString(clean)
			require.NoError(t, err)
			return s
		}())
		require.NotContains(t, summary, "shadow_v2")
		require.NotContains(t, result, "unlisted-private")
		return result
	}
	result := render(32768)
	require.Contains(t, result, `"incident":true`)
	require.Contains(t, result, `"reason":"hold"`)
	require.Contains(t, result, `"no_contract_or_sales"`)
	groups["g"].Candidates = make([]shadowCandidate, 800)
	require.Contains(t, render(32768), "candidates_and_skipped_groups")
	require.Contains(t, render(100), "size_limit")
	require.Equal(t, base, render(10))
	groups["g"].Input.NormalCost = math.NaN()
	require.Equal(t, base, render(32768))
	var repo *storage.Strategies
	require.Zero(t, repo.PlanDiagnosticBudget(len(strings.Repeat("大", 22000))))
	require.Equal(t, 1, repo.PlanDiagnosticBudget(65534))
}
